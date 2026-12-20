package masque

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/netip"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
	masquetransport "github.com/xtls/xray-core/transport/internet/masque"
	"github.com/xtls/xray-core/transport/internet/tls"
	"golang.zx2c4.com/wireguard/tun"
)

type fakeTunnelConn struct {
	mu      sync.Mutex
	reads   chan []byte
	written [][]byte
	closed  bool
	stall   chan struct{}
}

func newFakeTunnelConn() *fakeTunnelConn {
	return &fakeTunnelConn{reads: make(chan []byte, 16)}
}

func (c *fakeTunnelConn) Read(b []byte) (int, error) {
	p, ok := <-c.reads
	if !ok {
		return 0, io.EOF
	}
	return copy(b, p), nil
}

func (c *fakeTunnelConn) Write(b []byte) (int, error) {
	if c.stall != nil {
		<-c.stall
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.written = append(c.written, bytes.Clone(b))
	return len(b), nil
}

func (c *fakeTunnelConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.closed = true
		close(c.reads)
	}
	return nil
}

func (c *fakeTunnelConn) packets() [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.written
}

func (c *fakeTunnelConn) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *fakeTunnelConn) LocalAddr() net.Addr                { return &net.TCPAddr{} }
func (c *fakeTunnelConn) RemoteAddr() net.Addr               { return &net.TCPAddr{} }
func (c *fakeTunnelConn) SetDeadline(t time.Time) error      { return nil }
func (c *fakeTunnelConn) SetReadDeadline(t time.Time) error  { return nil }
func (c *fakeTunnelConn) SetWriteDeadline(t time.Time) error { return nil }

type fakeDevice struct {
	closes  atomic.Int32
	mu      sync.Mutex
	reads   chan []byte
	written [][]byte
	closed  bool
}

func (d *fakeDevice) File() *os.File           { return nil }
func (d *fakeDevice) MTU() (int, error)        { return 1280, nil }
func (d *fakeDevice) Name() (string, error)    { return "fake", nil }
func (d *fakeDevice) Events() <-chan tun.Event { return nil }
func (d *fakeDevice) BatchSize() int           { return 1 }

func (d *fakeDevice) Read(bufs [][]byte, sizes []int, offset int) (int, error) {
	p, ok := <-d.reads
	if !ok {
		return 0, os.ErrClosed
	}
	sizes[0] = copy(bufs[0][offset:], p)
	return 1, nil
}

func (d *fakeDevice) Write(bufs [][]byte, offset int) (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, b := range bufs {
		d.written = append(d.written, bytes.Clone(b[offset:]))
	}
	return len(bufs), nil
}

func (d *fakeDevice) Close() error {
	d.closes.Add(1)
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.closed {
		d.closed = true
		close(d.reads)
	}
	return nil
}

func (d *fakeDevice) packets() [][]byte {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.written
}

func ipPacket(src, dst string) []byte {
	s, d := netip.MustParseAddr(src), netip.MustParseAddr(dst)
	if s.Is4() {
		b := make([]byte, 20)
		b[0] = 0x45
		b[3] = byte(len(b))
		b[8] = 64
		copy(b[12:16], s.AsSlice())
		copy(b[16:20], d.AsSlice())
		return b
	}
	b := make([]byte, 40)
	b[0] = 0x60
	b[7] = 64
	copy(b[8:24], s.AsSlice())
	copy(b[24:40], d.AsSlice())
	return b
}

func newTestServer(t *testing.T) (*Server, *fakeDevice) {
	t.Helper()
	pool4, err := newAddressPool(netip.MustParsePrefix("10.14.0.1/24"))
	require.NoError(t, err)
	pool6, err := newAddressPool(netip.MustParsePrefix("fd14::1/64"))
	require.NoError(t, err)
	dev := &fakeDevice{reads: make(chan []byte, tunnelQueueSize*2)}
	s := &Server{
		mtu:     1280,
		dev:     dev,
		pools:   []*addressPool{pool4, pool6},
		local:   []netip.Addr{netip.MustParseAddr("10.14.0.1"), netip.MustParseAddr("fd14::1")},
		tunnels: make(map[netip.Addr]*serverTunnel),
	}
	return s, dev
}

func addTunnel(t *testing.T, s *Server) (*serverTunnel, *fakeTunnelConn) {
	t.Helper()
	return addUserTunnel(t, s, &protocol.MemoryUser{})
}

func addUserTunnel(t *testing.T, s *Server, user *protocol.MemoryUser) (*serverTunnel, *fakeTunnelConn) {
	t.Helper()
	conn := newFakeTunnelConn()
	tunnel := newServerTunnel(conn, user)
	for _, pool := range s.pools {
		addr, ok := pool.allocate()
		require.True(t, ok)
		tunnel.addrs = append(tunnel.addrs, addr)
	}
	require.True(t, s.register(tunnel))
	go s.writeToTunnel(tunnel)
	t.Cleanup(tunnel.close)
	return tunnel, conn
}

func TestServerRoutesTunnelPackets(t *testing.T) {
	s, dev := newTestServer(t)
	a, aConn := addTunnel(t, s)
	b, bConn := addTunnel(t, s)
	require.Equal(t, []netip.Addr{netip.MustParseAddr("10.14.0.2"), netip.MustParseAddr("fd14::2")}, a.addrs)
	require.Equal(t, []netip.Addr{netip.MustParseAddr("10.14.0.3"), netip.MustParseAddr("fd14::3")}, b.addrs)

	toB := ipPacket("10.14.0.2", "10.14.0.3")
	toB6 := ipPacket("fd14::2", "fd14::3")
	toServer := ipPacket("10.14.0.2", "10.14.0.1")
	toInternet := ipPacket("fd14::2", "2001:db8::1")
	for _, p := range [][]byte{
		toB,
		toB6,
		ipPacket("10.14.0.2", "10.14.0.9"),
		ipPacket("fd14::2", "fd14::99"),
		ipPacket("fd14::2", "fe80::1"),
		ipPacket("fd14::2", "ff02::1"),
		ipPacket("10.14.0.2", "224.0.0.251"),
		ipPacket("10.14.0.2", "10.14.0.2"),
		toServer,
		toInternet,
	} {
		aConn.reads <- p
	}
	aConn.Close()
	require.NoError(t, s.readFromTunnel(a))

	require.Eventually(t, func() bool { return len(bConn.packets()) == 2 }, time.Second, time.Millisecond)
	require.Equal(t, [][]byte{toB, toB6}, bConn.packets())
	require.Equal(t, [][]byte{toServer, toInternet}, dev.packets())
	require.Empty(t, aConn.packets())
}

func TestServerRoutesStackPackets(t *testing.T) {
	s, dev := newTestServer(t)
	_, aConn := addTunnel(t, s)
	_, bConn := addTunnel(t, s)
	require.NoError(t, s.Start())

	toA := ipPacket("192.0.2.1", "10.14.0.2")
	toB := ipPacket("2001:db8::1", "fd14::3")
	dev.reads <- toA
	dev.reads <- ipPacket("192.0.2.1", "10.14.0.9")
	dev.reads <- toB
	require.Eventually(t, func() bool {
		return len(aConn.packets()) == 1 && len(bConn.packets()) == 1
	}, time.Second, time.Millisecond)
	require.Equal(t, [][]byte{toA}, aConn.packets())
	require.Equal(t, [][]byte{toB}, bConn.packets())

	require.NoError(t, s.Close())
	require.True(t, aConn.isClosed())
	require.True(t, bConn.isClosed())
	require.False(t, s.register(&serverTunnel{}))
}

func TestServerSlowTunnelDoesNotBlockOthers(t *testing.T) {
	s, dev := newTestServer(t)
	_, aConn := addTunnel(t, s)
	_, bConn := addTunnel(t, s)
	aConn.stall = make(chan struct{})
	defer close(aConn.stall)
	require.NoError(t, s.Start())
	defer s.Close()

	for range tunnelQueueSize + 10 {
		dev.reads <- ipPacket("192.0.2.1", "10.14.0.2")
	}
	toB := ipPacket("192.0.2.1", "10.14.0.3")
	dev.reads <- toB
	require.Eventually(t, func() bool { return len(bConn.packets()) == 1 }, time.Second, time.Millisecond)
	require.Equal(t, [][]byte{toB}, bConn.packets())
}

func TestServerClosesTunnelConnections(t *testing.T) {
	s, _ := newTestServer(t)
	a, _ := addTunnel(t, s)
	conn := newFakeTunnelConn()
	require.True(t, a.track(conn))
	other := newFakeTunnelConn()
	require.True(t, a.track(other))
	a.untrack(other)

	s.release(a)
	require.True(t, conn.isClosed())
	require.False(t, other.isClosed())
	require.False(t, a.track(newFakeTunnelConn()))
	require.False(t, a.send(buf.New()))
}

func TestServerReleasesAddresses(t *testing.T) {
	s, _ := newTestServer(t)
	a, _ := addTunnel(t, s)
	s.release(a)
	require.Nil(t, s.lookup(netip.MustParseAddr("10.14.0.2")))
	b, _ := addTunnel(t, s)
	require.Equal(t, []netip.Addr{netip.MustParseAddr("10.14.0.3"), netip.MustParseAddr("fd14::3")}, b.addrs)
	for range 250 {
		addTunnel(t, s)
	}
	c, _ := addTunnel(t, s)
	require.Equal(t, netip.MustParseAddr("10.14.0.254"), c.addrs[0])
	addr, ok := s.pools[0].allocate()
	require.True(t, ok)
	require.Equal(t, netip.MustParseAddr("10.14.0.2"), addr)
	_, ok = s.pools[0].allocate()
	require.False(t, ok)
}

func TestServerRemoveUserClosesTunnels(t *testing.T) {
	s, _ := newTestServer(t)
	s.validator = newValidator()
	alice := &protocol.MemoryUser{Email: "a@example.com", Account: &MemoryAccount{Password: "p"}}
	bob := &protocol.MemoryUser{Email: "b@example.com", Account: &MemoryAccount{Password: "p"}}
	require.NoError(t, s.AddUser(context.Background(), alice))
	require.NoError(t, s.AddUser(context.Background(), bob))
	a, aConn := addUserTunnel(t, s, alice)
	_, bConn := addUserTunnel(t, s, bob)

	require.NoError(t, s.RemoveUser(context.Background(), "a@example.com"))
	require.True(t, aConn.isClosed())
	require.False(t, bConn.isClosed())
	require.Same(t, a, s.lookup(a.addrs[0]), "lease must survive until the reader exits")
	s.release(a)
	require.Nil(t, s.lookup(a.addrs[0]))
	require.Error(t, s.RemoveUser(context.Background(), "a@example.com"))
	require.Nil(t, s.validator.get("a@example.com", "p"))
	require.Equal(t, bob, s.validator.get("b@example.com", "p"))
}

func TestPacketDestination(t *testing.T) {
	v4 := make([]byte, 20)
	v4[0] = 0x45
	v4[3] = byte(len(v4))
	copy(v4[16:20], []byte{192, 0, 2, 1})
	addr, ok := packetDestination(v4)
	require.True(t, ok)
	require.Equal(t, netip.MustParseAddr("192.0.2.1"), addr)

	v6 := make([]byte, 40)
	v6[0] = 0x60
	dst := netip.MustParseAddr("2001:db8::1").As16()
	copy(v6[24:40], dst[:])
	addr, ok = packetDestination(v6)
	require.True(t, ok)
	require.Equal(t, netip.MustParseAddr("2001:db8::1"), addr)

	for _, b := range [][]byte{nil, v4[:19], v6[:39], {0x50}} {
		_, ok = packetDestination(b)
		require.False(t, ok)
	}
	for _, tc := range []struct {
		name   string
		packet []byte
		offset int
		value  byte
	}{
		{"short IHL", v4, 0, 0x44},
		{"missing options", v4, 0, 0x46},
		{"missing total length", v4, 3, 0},
		{"truncated IPv4", v4, 3, 21},
		{"truncated IPv6", v6, 5, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := bytes.Clone(tc.packet)
			b[tc.offset] = tc.value
			_, ok := packetDestination(b)
			require.False(t, ok)
		})
	}
}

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
	return &net.TCPAddr{IP: net.IP{10, 13, 0, 2}, Port: 1234}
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
	s := &Server{
		ctx:        context.Background(),
		dispatcher: dispatcher,
		tunnels:    map[netip.Addr]*serverTunnel{netip.MustParseAddr("10.13.0.2"): newServerTunnel(nil, &protocol.MemoryUser{})},
	}
	s.HandleConnection(conn, net.TCPDestination(net.ParseAddress("192.0.2.1"), 443))

	if dispatcher.closed != 0 {
		t.Fatal("the connection was closed with its writer, while the client may still be sending")
	}
	if got := conn.closed.Load(); got != 1 {
		t.Fatalf("connection closed %d times, want 1", got)
	}
}

type testRouting struct{ routing.Dispatcher }

func (testRouting) Type() any { return routing.DispatcherType() }

func testTransportContext(ctx context.Context, instance *core.Instance) context.Context {
	ctx = context.WithValue(ctx, core.XrayKey(1), instance)
	return session.ContextWithStreamSettings(ctx, &internet.MemoryStreamConfig{
		ProtocolSettings: &masquetransport.Config{},
		SecuritySettings: &tls.Config{},
	})
}

func TestServerMissingInputs(t *testing.T) {
	_, err := NewServer(t.Context(), nil)
	require.Error(t, err)
	config := &ServerConfig{Address: []string{"192.0.2.1/30"}}
	_, err = NewServer(t.Context(), config)
	require.Error(t, err)
	_, err = NewServer(testTransportContext(t.Context(), new(core.Instance)), config)
	require.Error(t, err)
	var s Server
	require.Error(t, s.Process(t.Context(), net.Network_TCP, new(masquetransport.ServerConn), nil))
	require.Error(t, s.Start())
	require.NoError(t, s.Close())
	require.NoError(t, s.Close())
}

func TestServerAuthorizationHeader(t *testing.T) {
	s := &Server{validator: newValidator()}
	user := &protocol.MemoryUser{Email: "u@example.org", Account: &MemoryAccount{Password: "p"}}
	require.NoError(t, s.AddUser(t.Context(), user))
	r := &http.Request{Header: make(http.Header)}
	require.Nil(t, s.authenticate(r))
	r.Header.Set("Authorization", "Basic !")
	require.Nil(t, s.authenticate(r))
	r.SetBasicAuth(user.Email, "p")
	require.Same(t, user, s.authenticate(r))
	r.Header.Add("Authorization", "Basic !")
	require.Nil(t, s.authenticate(r))
}

func TestServerDiagnosticsAndAddressReuse(t *testing.T) {
	instance := new(core.Instance)
	require.NoError(t, instance.AddFeature(testRouting{}))
	ctx, snapshot := WithDiagnostics(testTransportContext(t.Context(), instance))
	_, isolated := WithDiagnostics(ctx)
	config := &ServerConfig{Address: []string{"192.0.2.1/30", "fd00::1/126"}}
	s, err := NewServer(ctx, config)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	require.NoError(t, s.Start())
	require.NoError(t, s.Start())
	old, _ := addTunnel(t, s)
	_, ok := s.pools[0].allocate()
	require.False(t, ok)
	want := DiagnosticSnapshot{LeasedAddresses: 2, RunningServers: 1, ActiveServerTunnels: 1, PoolExhaustions: 1}
	require.Equal(t, want, snapshot())
	s.release(old)
	current, conn := addTunnel(t, s)
	require.Equal(t, old.addrs[0], current.addrs[0])
	s.release(old)
	_, ok = s.pools[0].allocate()
	require.False(t, ok, "stale release freed the new lease")
	conn.reads <- []byte{0x45}
	require.NoError(t, conn.Close())
	require.NoError(t, s.readFromTunnel(current))
	want.InvalidPackets++
	want.PoolExhaustions++
	require.Equal(t, want, snapshot())
	require.NoError(t, s.Close())
	require.Equal(t, DiagnosticSnapshot{PoolExhaustions: 2, InvalidPackets: 1}, snapshot())
	require.Zero(t, isolated())
}

func TestConcurrentServerShutdown(t *testing.T) {
	s, dev := newTestServer(t)
	ctx, snapshot := WithDiagnostics(t.Context())
	s.diagnostics = diagnosticsFromContext(ctx)
	for _, p := range s.pools {
		p.diagnostics = s.diagnostics
	}
	tun, conn := addTunnel(t, s)
	tracked := new(stackConn)
	require.True(t, tun.track(tracked))
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Go(func() {
			<-start
			switch i % 4 {
			case 0:
				if err := s.Start(); err != nil && err != io.ErrClosedPipe {
					t.Error(err)
				}
			case 1:
				if err := s.Close(); err != nil {
					t.Error(err)
				}
			case 2:
				s.release(tun)
			case 3:
				b := buf.New()
				if !tun.send(b) {
					b.Release()
				}
			}
			_ = snapshot()
		})
	}
	close(start)
	wg.Wait()
	require.ErrorIs(t, s.Start(), io.ErrClosedPipe)
	require.True(t, conn.isClosed())
	require.Equal(t, int32(1), tracked.closed.Load())
	require.Equal(t, int32(1), dev.closes.Load())
	require.Empty(t, tun.queue)
	require.Zero(t, snapshot())
}
