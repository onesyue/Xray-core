package wireguard

import (
	"context"
	"io"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/dns"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
	"golang.zx2c4.com/wireguard/device"
)

// stackConn is a TCP connection as the stack hands it over: it is its own buf.Writer.
type stackConn struct {
	net.Conn
	closed atomic.Int32
}

func (c *stackConn) Read([]byte) (int, error) { return 0, io.EOF }

func (c *stackConn) WriteMultiBuffer(mb buf.MultiBuffer) error {
	buf.ReleaseMulti(mb)
	return nil
}

func (c *stackConn) Close() error {
	c.closed.Add(1)
	return nil
}

func (c *stackConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.IP{10, 0, 0, 2}, Port: 1234}
}

// closingDispatcher does what an outbound does when the other side has no more to send.
type closingDispatcher struct {
	routing.Dispatcher
	conn   *stackConn
	closed int32
}

func (d *closingDispatcher) DispatchLink(_ context.Context, _ net.Destination, link *transport.Link) error {
	common.Close(link.Writer)
	d.closed = d.conn.closed.Load()
	return nil
}

func TestServerKeepsConnectionOpenWhenWriterCloses(t *testing.T) {
	conn := &stackConn{}
	dispatcher := &closingDispatcher{conn: conn}
	users := &sync.Map{}
	users.Store([32]byte{1}, &protocol.MemoryUser{
		Email:   "love@xray.com",
		Account: &MemoryAccount{AllowedIPs: []netip.Prefix{netip.MustParsePrefix("10.0.0.2/32")}},
	})
	ctx, counters := WithDiagnostics(context.WithValue(t.Context(), core.XrayKey(1), new(core.Instance)))
	s := &Server{ctx: detachedServerContext(ctx), dispatcher: dispatcher, users: users}
	s.HandleConnection(conn, net.TCPDestination(net.ParseAddress("192.0.2.1"), 443))

	if n, e, c := counters.Snapshot(); n != 1 || e != 0 || c != 1 {
		t.Fatalf("inbound totals = %d %d %d", n, e, c)
	}
	if dispatcher.closed != 0 {
		t.Fatal("the connection was closed with its writer, while the peer may still be sending")
	}
	if got := conn.closed.Load(); got != 1 {
		t.Fatalf("connection closed %d times, want 1", got)
	}
}

func TestWireGuardDiagnostics(t *testing.T) {
	if startSession(t.Context()) != nil {
		t.Fatal("diagnostics enabled by default")
	}
	ctx, d := WithDiagnostics(t.Context())
	child, other := WithDiagnostics(ctx)
	server := &Server{ctx: child}
	server.HandleConnection(nil, net.Destination{})
	if server.Process(ctx, net.Network_Unknown, nil, nil) != nil {
		t.Fatal("unexpected process error")
	}
	h := new(Handler)
	for _, outbounds := range [][]*session.Outbound{nil, {nil}, {{}}, {{Target: net.Destination{Network: net.Network_TCP}}}} {
		if h.Process(session.ContextWithOutbounds(ctx, outbounds), nil, nil) == nil {
			t.Fatal("accepted invalid outbound")
		}
	}
	if n, e, c := d.Snapshot(); n != 5 || e != 4 || c != n {
		t.Fatalf("totals = %d %d %d", n, e, c)
	}
	if n, e, c := other.Snapshot(); n != 1 || e != 1 || c != 1 {
		t.Fatalf("child totals = %d %d %d", n, e, c)
	}
}

func TestServerStartAfterClose(t *testing.T) {
	s := &Server{tun: testDevice()}
	for range 2 {
		if err := s.Close(); err != nil {
			t.Fatal("server close failed")
		}
	}
	if s.Start() == nil {
		t.Fatal("closed device was reused")
	}
}

type emptyDNS struct{ dns.Client }

func (emptyDNS) LookupIP(string, dns.IPOption) ([]net.IP, uint32, error) { return nil, 0, nil }

func TestWireGuardInvalidConfiguration(t *testing.T) {
	for _, cfg := range []*DeviceConfig{nil, {Peers: []*PeerConfig{nil}}} {
		if _, err := NewClient(t.Context(), cfg); err == nil {
			t.Fatal("accepted invalid client configuration")
		}
	}
	cfg := &DeviceConfig{
		Peers: []*PeerConfig{{PublicKey: "invalid", Endpoint: "test.invalid"}},
		DNS:   []string{"invalid"},
	}
	if _, err := NewClient(t.Context(), cfg); err == nil || !strings.Contains(err.Error(), "域名服务器") {
		t.Fatal("missing invalid DNS configuration error")
	}
	if _, err := NewServer(t.Context(), nil); err == nil {
		t.Fatal("accepted nil server configuration")
	}
	if _, err := NewServer(t.Context(), &DeviceConfig{}); err == nil {
		t.Fatal("accepted missing inbound settings")
	}
	for _, cfg := range []*internet.MemoryStreamConfig{nil, {}} {
		if _, err := MakeResolveLocal(emptyDNS{}, cfg)("test.invalid"); err != dns.ErrEmptyResponse {
			t.Fatal("empty lookup did not return the DNS error")
		}
	}
}

func TestDNSCacheOwnsResults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var c cache
		source := []string{"original"}
		c.Cache("test.invalid", source, 1)
		source[0] = "changed"
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				got := c.LookupHost("test.invalid")
				if len(got) != 1 || got[0] != "original" {
					t.Error("cache shares caller data")
					return
				}
				got[0] = "changed"
			})
		}
		wg.Wait()
		if got := c.LookupHost("test.invalid"); len(got) != 1 || got[0] != "original" {
			t.Fatal("cache was modified by a reader")
		}
		// Advance the virtual clock past the cleanup tick.
		<-time.After(time.Minute + time.Second)
		synctest.Wait()
		if c.running || len(c.m) != 0 {
			t.Fatal("cache cleanup did not stop")
		}
	})
}

func TestServerFailedStartClosesDevice(t *testing.T) {
	dev := testDevice()
	s := &Server{
		tun: dev, users: new(sync.Map),
		conf: &DeviceConfig{SecretKey: "invalid"},
		src:  net.UDPDestination(net.LocalHostIP, 0),
	}
	if s.Start() == nil || s.dev != nil || s.tun != nil {
		t.Fatal("failed initialization retained the device")
	}
	select {
	case <-dev.closed:
	default:
		t.Fatal("device left open")
	}
	if s.Start() == nil || s.Close() != nil {
		t.Fatal("unexpected lifecycle after startup failure")
	}
}

type testOutbound struct{ outbound.Handler }

func TestWireGuardMissingContextFeatures(t *testing.T) {
	cfg := &DeviceConfig{Peers: []*PeerConfig{{PublicKey: "invalid", Endpoint: "test.invalid"}}}
	ctx := session.ContextWithFullHandler(t.Context(), testOutbound{})
	ctx = session.ContextWithStreamSettings(ctx, new(internet.MemoryStreamConfig))
	ctx = session.ContextWithInbound(ctx, new(session.Inbound))
	ctx = session.ContextWithContent(ctx, new(session.Content))
	for _, parent := range []context.Context{ctx, context.WithValue(ctx, core.XrayKey(1), new(core.Instance))} {
		if _, err := NewClient(parent, cfg); err == nil {
			t.Fatal("accepted missing client features")
		}
		if _, err := NewServer(parent, cfg); err == nil {
			t.Fatal("accepted missing server features")
		}
	}
}

func TestWireGuardMissingAccount(t *testing.T) {
	s := &Server{dev: new(device.Device)}
	for _, user := range []*protocol.MemoryUser{nil, {}, {Account: (*MemoryAccount)(nil)}} {
		if s.AddUser(t.Context(), user) == nil {
			t.Fatal("accepted invalid account")
		}
	}
}
