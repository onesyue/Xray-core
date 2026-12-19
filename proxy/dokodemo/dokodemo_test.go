package dokodemo

import (
	"context"
	"errors"
	"io"
	stdnet "net"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
)

type packetConn struct {
	net.PacketConn
	closes  atomic.Int32
	writes  atomic.Int32
	started chan struct{}
	done    chan struct{}
	short   bool
}

func (c *packetConn) WriteTo(p []byte, _ net.Addr) (int, error) {
	c.writes.Add(1)
	if c.started != nil {
		c.started <- struct{}{}
		<-c.done
		return 0, io.ErrClosedPipe
	}
	if c.short {
		return len(p) - 1, nil
	}
	return len(p), nil
}

func (c *packetConn) Close() error {
	if c.closes.Add(1) == 1 && c.done != nil {
		close(c.done)
	}
	return nil
}

func packet(dest *net.Destination) *buf.Buffer {
	b := buf.New()
	b.WriteByte('x')
	b.UDP = dest
	return b
}

func TestPacketWriterCloseDuringWrite(t *testing.T) {
	ctx, snapshot := WithDiagnostics(context.Background())
	dest := net.UDPDestination(net.LocalHostIP, 53)
	conn := &packetConn{started: make(chan struct{}), done: make(chan struct{})}
	w := NewPacketWriter(conn, &dest, 0, nil).(*PacketWriter)
	w.counters = diagnosticsFrom(ctx)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := w.WriteMultiBuffer(buf.MultiBuffer{packet(&dest)}); err != nil {
				t.Error("redirect write failed")
			}
			_ = snapshot()
		}()
	}
	for range 8 {
		<-conn.started
	}
	w.Close()
	wg.Wait()
	w.Close()
	mb := buf.MultiBuffer{packet(&dest), packet(nil)}
	if err := w.WriteMultiBuffer(mb); err != io.ErrClosedPipe || mb[0] != nil || mb[1] != nil {
		t.Fatal("closed writer retained or sent payload")
	}
	if conn.closes.Load() != 1 || conn.writes.Load() != 8 || snapshot() != (DiagnosticSnapshot{PacketsDropped: 10}) {
		t.Fatal("incorrect close ownership or drop counts")
	}
}

func TestPacketWriterOutcomes(t *testing.T) {
	ctx, snapshot := WithDiagnostics(context.Background())
	dest := net.UDPDestination(net.LocalHostIP, 53)
	conn := new(packetConn)
	w := NewPacketWriter(conn, &dest, 0, nil).(*PacketWriter)
	w.counters = diagnosticsFrom(ctx)
	if err := w.WriteMultiBuffer(buf.MultiBuffer{packet(&dest), packet(nil)}); err != nil {
		t.Fatal("valid data rejected")
	}
	bad := packet(&net.Destination{})
	remaining := packet(nil)
	if err := w.WriteMultiBuffer(buf.MultiBuffer{bad, remaining}); err == nil || bad.Len() != 0 || remaining.Len() != 0 {
		t.Fatal("invalid metadata or retained buffers")
	}
	conn.short = true
	if err := w.WriteMultiBuffer(buf.MultiBuffer{packet(nil)}); err != io.ErrShortWrite {
		t.Fatal("short write accepted")
	}
	if err := w.WriteMultiBuffer(buf.MultiBuffer{packet(&dest)}); err != nil {
		t.Fatal("redirect failure changed batch result")
	}
	if len(w.conns) != 0 || conn.closes.Load() != 1 {
		t.Fatal("failed socket retained")
	}
	w.Close()
	if conn.closes.Load() != 1 || snapshot() != (DiagnosticSnapshot{PacketsWritten: 2, PacketsDropped: 4}) {
		t.Fatal("incorrect packet totals")
	}
}

func TestPacketFileOwnership(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "packet")
	if err != nil {
		t.Fatal("temporary file unavailable")
	}
	if conn, err := takePacketFile(f); err == nil || conn != nil {
		t.Fatal("file accepted as socket")
	}
	if _, err := f.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatal("conversion failed to release descriptor")
	}
	udp, err := stdnet.ListenUDP("udp4", &stdnet.UDPAddr{IP: net.LocalHostIP.IP()})
	if err != nil {
		t.Fatal("loopback socket unavailable")
	}
	defer udp.Close()
	f, err = udp.File()
	if err != nil {
		t.Fatal("cannot obtain socket descriptor")
	}
	conn, err := takePacketFile(f)
	if err != nil {
		t.Fatal("socket conversion failed")
	}
	defer conn.Close()
	if _, err := f.Stat(); !errors.Is(err, os.ErrClosed) || conn.LocalAddr() == nil {
		t.Fatal("bad socket ownership after conversion")
	}
}

type testAddress string

func (a testAddress) Network() string { return "tcp" }
func (a testAddress) String() string  { return string(a) }

type testConn struct {
	net.Conn
	addr testAddress
}

func (c testConn) RemoteAddr() net.Addr { return testAddress("remote") }
func (c testConn) LocalAddr() net.Addr  { return c.addr }

type testDispatcher struct {
	routing.Dispatcher
	err error
}

func (d testDispatcher) DispatchLink(_ context.Context, _ net.Destination, _ *transport.Link) error {
	return d.err
}

func TestDestinationDiagnostics(t *testing.T) {
	if diagnosticsFrom(context.Background()) != nil {
		t.Fatal("default enabled")
	}
	ctx, snapshot := WithDiagnostics(context.Background())
	ctx = session.ContextWithInbound(ctx, &session.Inbound{})
	d := &DokodemoDoor{config: &Config{}, rewriteAddress: net.DomainAddress("example.invalid")}
	for _, addr := range []testAddress{"host:invalid", "host:65536"} {
		if err := d.Process(ctx, net.Network_TCP, testConn{addr: addr}, testDispatcher{}); err == nil {
			t.Fatal("bad port accepted")
		}
	}
	d.portMap = map[string]string{"80": ":invalid"}
	c := testConn{addr: "host:80"}
	if err := d.Process(ctx, net.Network_TCP, c, testDispatcher{}); err == nil {
		t.Fatal("bad mapped port accepted")
	}
	d.portMap = nil
	for _, result := range []error{nil, io.EOF, io.ErrUnexpectedEOF} {
		err := d.Process(ctx, net.Network_TCP, c, testDispatcher{err: result})
		if !errors.Is(err, result) {
			t.Fatal("dispatch result changed")
		}
	}
	d.config.FollowRedirect = true
	target := net.UDPDestination(net.LocalHostIP, 53)
	ctx = session.ContextWithOutbounds(ctx, []*session.Outbound{{Target: target}})
	if err := d.Process(ctx, net.Network_UDP, c, testDispatcher{}); err == nil {
		t.Fatal("invalid UDP return address accepted")
	}
	first := snapshot()
	first.AuthSkipped = 0
	want := DiagnosticSnapshot{AuthSkipped: 7, DestinationsAccepted: 4, DestinationsRejected: 3, SessionsCompleted: 1, SessionsEOF: 1, SessionsFailed: 5}
	if snapshot() != want {
		t.Fatalf("unexpected totals %+v", snapshot())
	}
}

func TestNetworkDoesNotAliasConfig(t *testing.T) {
	for _, network := range []net.Network{net.Network_TCP, net.Network_UDP} {
		storage := []net.Network{network, net.Network_Unknown}
		d := &DokodemoDoor{config: &Config{AllowedNetworks: storage[:1]}}
		got := d.Network()
		if network == net.Network_TCP && (len(got) != 2 || got[1] != net.Network_UNIX) {
			t.Fatal("missing unix support")
		}
		got[0] = net.Network_Unknown
		if storage[0] != network || storage[1] != net.Network_Unknown {
			t.Fatal("network list aliases configuration")
		}
	}
}
