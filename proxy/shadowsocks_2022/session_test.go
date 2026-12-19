package shadowsocks_2022

import (
	"bytes"
	"context"
	"io"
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
	"github.com/xtls/xray-core/common/signal"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/proxy"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
)

type testPolicy struct {
	policy.Manager
	idle time.Duration
}

func (p testPolicy) ForLevel(uint32) policy.Session {
	return policy.Session{Timeouts: policy.Timeout{ConnectionIdle: p.idle, UplinkOnly: p.idle, DownlinkOnly: p.idle}}
}

type testConn struct {
	net.Conn
	writes atomic.Int32
	closes atomic.Int32
}

func (*testConn) RemoteAddr() net.Addr          { return nil }
func (*testConn) Read([]byte) (int, error)      { return 0, io.EOF }
func (c *testConn) Write(b []byte) (int, error) { c.writes.Add(1); return len(b), nil }
func (c *testConn) Close() error                { c.closes.Add(1); return nil }

type testDialer struct {
	internet.Dialer
	conn *testConn
}

func (d testDialer) Dial(context.Context, net.Destination) (stat.Connection, error) {
	return d.conn, nil
}

type testDispatcher struct {
	routing.Dispatcher
	link  *transport.Link
	calls atomic.Int32
}

func (d *testDispatcher) Dispatch(context.Context, net.Destination) (*transport.Link, error) {
	d.calls.Add(1)
	return d.link, nil
}

func TestSessionDiagnostics(t *testing.T) {
	if startSession(t.Context()) != nil {
		t.Fatal("diagnostics enabled by default")
	}
	ctx, d := WithDiagnostics(t.Context())
	child, separate := WithDiagnostics(ctx)
	for _, in := range []proxy.Inbound{new(Inbound), new(MultiUserInbound), new(RelayInbound)} {
		if in.Process(child, net.Network_TCP, new(testConn), new(testDispatcher)) == nil {
			t.Fatal("accepted missing inbound")
		}
		if in.Process(session.ContextWithInbound(child, new(session.Inbound)), net.Network_UDP, nil, nil) == nil {
			t.Fatal("accepted missing connection")
		}
	}
	if s, e, c := separate.Snapshot(); s != 6 || e != s || c != s {
		t.Fatalf("inbound totals = %d %d %d", s, e, c)
	}
	dest := net.UDPDestination(net.DomainAddress("test.invalid"), 80)
	method := common.Must2(GetCipherMethod(MethodAES128GCM))
	codec := common.Must2(NewUDPPacketCodec(method, [][]byte{make([]byte, method.KeySaltLength)}))
	out := &Outbound{server: dest, udpCodec: codec, policyManager: testPolicy{idle: time.Minute}}
	for _, obs := range [][]*session.Outbound{nil, {nil}, {{}}, {{Target: dest}}} {
		if out.Process(session.ContextWithOutbounds(ctx, obs), nil, nil) == nil {
			t.Fatal("accepted incomplete outbound")
		}
	}
	conn := new(testConn)
	link := &transport.Link{Reader: buf.NewReader(bytes.NewReader(nil)), Writer: buf.Discard}
	ctx = session.ContextWithOutbounds(ctx, []*session.Outbound{{Target: dest}})
	if err := out.Process(ctx, link, testDialer{conn: conn}); err != nil || conn.closes.Load() != 1 {
		t.Fatal("empty UDP session did not shut down cleanly")
	}
	if s, e, c := d.Snapshot(); s != 5 || e != 4 || c != s {
		t.Fatalf("outbound totals = %d %d %d", s, e, c)
	}
}

func TestMissingConfigurations(t *testing.T) {
	ctx := t.Context()
	if _, err := NewServer(ctx, nil); err == nil {
		t.Fatal("accepted nil server configuration")
	}
	if _, err := NewMultiServer(ctx, nil); err == nil {
		t.Fatal("accepted nil multi-user configuration")
	}
	if _, err := NewRelayServer(ctx, nil); err == nil {
		t.Fatal("accepted nil relay configuration")
	}
	for _, cfg := range []*ClientConfig{nil, {}, {Address: new(net.IPOrDomain)}} {
		if _, err := NewClient(ctx, cfg); err == nil {
			t.Fatal("accepted incomplete client configuration")
		}
	}
	multi := new(MultiUserInbound)
	if multi.AddUser(ctx, nil) == nil || multi.AddUser(ctx, &protocol.MemoryUser{Account: (*MemoryAccount)(nil)}) == nil {
		t.Fatal("accepted missing account")
	}
	v := common.Must2(core.New(&core.Config{}))
	defer v.Close()
	ctx = context.WithValue(ctx, core.XrayKey(1), v)
	cfg := &MultiUserServerConfig{Method: MethodAES128GCM, Key: string(make([]byte, 16)), Users: []*protocol.User{nil}}
	if _, err := NewMultiServer(ctx, cfg); err == nil {
		t.Fatal("accepted nil user")
	}
	relay := &RelayServerConfig{Method: cfg.Method, Key: cfg.Key, Destinations: []*RelayDestination{nil}}
	if _, err := NewRelayServer(ctx, relay); err == nil {
		t.Fatal("accepted nil destination")
	}
}

type testReader struct {
	done   chan struct{}
	closes atomic.Int32
}

func (r *testReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	<-r.done
	return nil, io.EOF
}

func (r *testReader) Interrupt() {
	if r.closes.Add(1) == 1 {
		close(r.done)
	}
}

func TestUDPSessionLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		manager := NewUDPSessionManager(time.Minute)
		old := manager.GetOrCreate(1)
		old.Close()
		s := manager.GetOrCreate(1)
		if s == old {
			t.Fatal("closed session retained before dispatch")
		}
		s.User = new(protocol.MemoryUser)
		parent := new(session.Inbound)
		ctx := session.ContextWithInbound(t.Context(), parent)
		reader := &testReader{done: make(chan struct{})}
		dispatcher := &testDispatcher{link: &transport.Link{Reader: reader, Writer: buf.Discard}}
		conn := new(testConn)
		wrapped := &stat.CounterConnection{Connection: conn}
		ensure := func() (*transport.Link, error) {
			return s.EnsureLink(ctx, conn, net.Destination{}, dispatcher, testPolicy{idle: time.Minute}, nil)
		}
		s.UpdateConn(conn)
		s.UpdateConn(wrapped)
		if s.WriteToClient(nil) != nil || conn.writes.Load() != 1 {
			t.Fatal("connection type change lost the writer")
		}
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				if link, err := ensure(); err != nil || link != dispatcher.link {
					t.Error("dispatch failed")
				}
				s.UpdateConn(wrapped)
				if s.WriteToClient(nil) != nil {
					t.Error("lost session connection")
				}
			})
		}
		wg.Wait()
		if parent.User != nil || dispatcher.calls.Load() != 1 {
			t.Fatal("parent changed or link dispatched more than once")
		}
		manager.Delete(1)
		replacement := manager.GetOrCreate(1)
		for range 8 {
			wg.Go(s.Close)
			wg.Go(func() { s.UpdateConn(conn) })
		}
		wg.Wait()
		synctest.Wait()
		if reader.closes.Load() != 1 || manager.GetOrCreate(1) != replacement {
			t.Fatal("duplicate shutdown or replacement evicted")
		}
		if _, err := ensure(); err == nil || s.updateConn(conn) || s.WriteToClient(nil) == nil {
			t.Fatal("closed session reused")
		}
	})
}

func TestUDPSessionRejectedLinks(t *testing.T) {
	for _, link := range []*transport.Link{nil, {Writer: buf.Discard}, {Reader: buf.NewReader(bytes.NewReader(nil)), Writer: buf.Discard}} {
		s := new(ServerUDPSession)
		d := &testDispatcher{link: link}
		if _, err := s.EnsureLink(t.Context(), new(testConn), net.Destination{}, d, testPolicy{}, nil); err == nil {
			t.Fatal("accepted incomplete link or immediately expired session")
		}
		s.Close()
	}
}

type finalReader struct{ b *buf.Buffer }

func (r finalReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	return buf.MultiBuffer{r.b}, io.EOF
}

func TestUDPResponseReleasesBufferOnError(t *testing.T) {
	b := buf.New()
	s := new(ServerUDPSession)
	s.timer = signal.CancelAfterInactivity(t.Context(), func() {}, time.Minute)
	handleUDPResponse(s, &transport.Link{Reader: finalReader{b}}, net.Destination{}, nil)
	if b.Cap() != 0 {
		t.Fatal("buffer retained on read failure")
	}
}

func TestConcurrentServerStreamWrites(t *testing.T) {
	method := common.Must2(GetCipherMethod(MethodAES128GCM))
	key, salt := make([]byte, method.KeySaltLength), make([]byte, method.KeySaltLength)
	var output bytes.Buffer
	writer := NewServerStreamWriter(&output, method, key, salt)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if _, err := writer.Write([]byte{1}); err != nil {
				t.Error("write failed")
			}
		})
		wg.Go(func() {
			if writer.WriteMultiBuffer(buf.MergeBytes(nil, []byte{2})) != nil {
				t.Error("buffer write failed")
			}
		})
		wg.Go(func() {
			if writer.Close() != nil {
				t.Error("close failed")
			}
		})
	}
	wg.Wait()
	reader, err := ReadTCPResponse(&output, method, key, salt)
	if err != nil {
		t.Fatal("invalid response")
	}
	var received bytes.Buffer
	if buf.Copy(reader, buf.NewWriter(&received)) != nil || bytes.Count(received.Bytes(), []byte{1}) != 8 || bytes.Count(received.Bytes(), []byte{2}) != 8 {
		t.Fatal("lost or corrupted concurrent writes")
	}
}

func TestConcurrentUDPSessionPackets(t *testing.T) {
	method := common.Must2(GetCipherMethod(MethodAES128GCM))
	key := make([]byte, method.KeySaltLength)
	client := common.Must2(NewUDPPacketCodec(method, [][]byte{key}))
	server := common.Must2(NewUDPServerCodec(method, key, time.Minute))
	s := common.Must2(client.NewClientSession())
	dest := net.UDPDestination(net.DomainAddress("test.invalid"), 80)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range 16 {
		packet := common.Must2(s.EncodePacket(dest, []byte{byte(i)}))
		wg.Go(func() {
			defer packet.Release()
			<-start
			got, err := server.DecodePacket(packet.Bytes())
			if err != nil || !bytes.Equal(got.Payload, []byte{byte(i)}) {
				t.Error("concurrent decode failed")
			}
		})
	}
	close(start)
	wg.Wait()
}
