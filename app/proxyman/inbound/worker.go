package inbound

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/app/proxyman/internal/handlers"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	c "github.com/xtls/xray-core/common/ctx"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/common/signal/done"
	"github.com/xtls/xray-core/common/task"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/features/stats"
	"github.com/xtls/xray-core/proxy"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
	"github.com/xtls/xray-core/transport/internet/tcp"
	"github.com/xtls/xray-core/transport/internet/udp"
	"github.com/xtls/xray-core/transport/pipe"
)

type worker interface {
	Start() error
	StopAccepting() error
	closeWorker() error // release worker resources, leaving the shared proxy to its owner
	Port() net.Port
	Proxy() proxy.Inbound
}

// The listener is published once. Stop is terminal, even if it wins the
// race with Start. A failed listen can be retried until then.
type workerLifecycle struct {
	mu               sync.Mutex
	started, stopped bool
	stopErr          error
}

func (l *workerLifecycle) start(ctx context.Context, listen func() error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped {
		return errors.New("inbound worker stopped")
	}
	if l.started {
		return nil
	}
	err := listen()
	l.started = err == nil
	if d := diagnosticsFromContext(ctx); d != nil {
		if err != nil {
			d.startErrors.Add(1)
		} else {
			d.starts.Add(1)
		}
	}
	return err
}

func (l *workerLifecycle) stop(ctx context.Context, closeListener func() error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped {
		return l.stopErr
	}
	l.stopped = true
	l.stopErr = closeListener()
	if d := diagnosticsFromContext(ctx); d != nil && l.started {
		d.stops.Add(1)
		if l.stopErr != nil {
			d.stopErrors.Add(1)
		}
	}
	return l.stopErr
}

func logProcessError(ctx context.Context, err error) {
	if d := diagnosticsFromContext(ctx); d != nil {
		d.processErrors.Add(1)
	}
	errors.LogInfoInner(ctx, err, "connection ends")
}

type tcpWorker struct {
	address         net.Address
	port            net.Port
	proxy           proxy.Inbound
	stream          *internet.MemoryStreamConfig
	recvOrigDest    bool
	tag             string
	dispatcher      routing.Dispatcher
	sniffingRequest session.SniffingRequest
	uplinkCounter   stats.Counter
	downlinkCounter stats.Counter

	lifecycle workerLifecycle
	hub       internet.Listener
	closeOnce sync.Once
	closeErr  error

	ctx context.Context
}

func getTProxyType(s *internet.MemoryStreamConfig) internet.SocketConfig_TProxyMode {
	if s == nil || s.SocketSettings == nil {
		return internet.SocketConfig_Off
	}
	return s.SocketSettings.Tproxy
}

func (w *tcpWorker) callback(conn stat.Connection) {
	ctx, cancel := context.WithCancel(nonNilContext(w.ctx))
	sid := session.NewID()
	ctx = c.ContextWithID(ctx, sid)

	outbounds := []*session.Outbound{{}}
	if w.recvOrigDest {
		var dest net.Destination
		switch getTProxyType(w.stream) {
		case internet.SocketConfig_Redirect:
			d, err := tcp.GetOriginalDestination(conn)
			if err != nil {
				errors.LogInfoInner(ctx, err, "failed to get original destination")
			} else {
				dest = d
			}
		case internet.SocketConfig_TProxy:
			dest = net.DestinationFromAddr(conn.LocalAddr())
		}

		if dest.IsValid() {
			// Check if try to connect to this inbound itself (can cause loopback)
			var isLoopBack bool
			if w.address == net.AnyIP || w.address == net.AnyIPv6 {
				if dest.Port.Value() == w.port.Value() && IsLocal(dest.Address.IP()) {
					isLoopBack = true
				}
			} else {
				// A listener may accept before ListenTCP returns its hub.
				w.lifecycle.mu.Lock()
				isLoopBack = w.hub != nil && w.hub.Addr().String() == dest.NetAddr()
				w.lifecycle.mu.Unlock()
			}
			if isLoopBack {
				cancel()
				conn.Close()
				errors.LogError(ctx, errors.New("loopback connection detected"))
				return
			}
			outbounds[0].Target = dest
		}
	}
	ctx = session.ContextWithOutbounds(ctx, outbounds)

	if w.uplinkCounter != nil || w.downlinkCounter != nil {
		conn = &stat.CounterConnection{
			Connection:   conn,
			ReadCounter:  w.uplinkCounter,
			WriteCounter: w.downlinkCounter,
		}
	}
	ctx = session.ContextWithInbound(ctx, &session.Inbound{
		Source:  net.DestinationFromAddr(conn.RemoteAddr()),
		Local:   net.DestinationFromAddr(conn.LocalAddr()),
		Gateway: net.TCPDestination(w.address, w.port),
		Tag:     w.tag,
		Conn:    conn,
	})

	content := new(session.Content)
	content.SniffingRequest = w.sniffingRequest
	ctx = session.ContextWithContent(ctx, content)

	if err := w.proxy.Process(ctx, net.Network_TCP, conn, w.dispatcher); err != nil {
		logProcessError(ctx, err)
	}
	cancel()
	conn.Close()
}

func (w *tcpWorker) Proxy() proxy.Inbound {
	return w.proxy
}

func (w *tcpWorker) Start() error {
	return w.lifecycle.start(w.ctx, w.listen)
}

func (w *tcpWorker) listen() error {
	if w.address == nil || handlers.IsNil(w.proxy) {
		return errors.New("missing TCP worker address or proxy")
	}
	ctx := roleInboundListenContext(w.proxy, diagnosticsFromContext(w.ctx))
	hub, err := internet.ListenTCP(ctx, w.address, w.port, w.stream, func(conn stat.Connection) {
		go w.callback(conn)
	})
	if err != nil {
		return errors.New("failed to listen TCP on ", w.port).Base(err)
	}
	w.hub = hub
	return nil
}

func (w *tcpWorker) closeWorker() error {
	return w.StopAccepting()
}

// Close releases a standalone worker and its protocol.
func (w *tcpWorker) Close() error {
	w.closeOnce.Do(func() {
		w.closeErr = w.StopAccepting()
		if !handlers.IsNil(w.proxy) {
			w.closeErr = errors.Combine(w.closeErr, common.Close(w.proxy))
		}
	})
	return w.closeErr
}

func (w *tcpWorker) StopAccepting() error {
	return w.lifecycle.stop(w.ctx, func() error { return common.Close(w.hub) })
}

func (w *tcpWorker) Port() net.Port {
	return w.port
}

type udpConn struct {
	lastActivityTime int64 // in seconds
	reader           buf.Reader
	writer           buf.Writer
	output           func([]byte) (int, error)
	remote           net.Addr
	local            net.Addr
	done             *done.Instance
	uplink           stats.Counter
	downlink         stats.Counter
	ctx              context.Context
	closeOnce        sync.Once
	cancel           context.CancelFunc
}

func (c *udpConn) updateActivity() {
	atomic.StoreInt64(&c.lastActivityTime, time.Now().Unix())
}

// ReadMultiBuffer implements buf.Reader
func (c *udpConn) ReadMultiBuffer() (buf.MultiBuffer, error) {
	mb, err := c.reader.ReadMultiBuffer()
	if err != nil {
		return nil, err
	}
	c.updateActivity()

	if c.uplink != nil {
		c.uplink.Add(int64(mb.Len()))
	}

	return mb, nil
}

func (c *udpConn) Read(buf []byte) (int, error) {
	panic("not implemented")
}

// Write implements io.Writer.
func (c *udpConn) Write(buf []byte) (int, error) {
	n, err := c.output(buf)
	if c.downlink != nil {
		c.downlink.Add(int64(n))
	}
	if err == nil {
		c.updateActivity()
	}
	return n, err
}

func (c *udpConn) Close() error {
	c.closeOnce.Do(func() {
		if c.cancel != nil {
			c.cancel()
		}
		common.Must(c.done.Close())
		common.Must(common.Close(c.writer))
	})
	return nil
}

func (c *udpConn) RemoteAddr() net.Addr {
	return c.remote
}

func (c *udpConn) LocalAddr() net.Addr {
	return c.local
}

func (*udpConn) SetDeadline(time.Time) error {
	return nil
}

func (*udpConn) SetReadDeadline(time.Time) error {
	return nil
}

func (*udpConn) SetWriteDeadline(time.Time) error {
	return nil
}

type connID struct {
	src  net.Destination
	dest net.Destination
}

type udpWorker struct {
	sync.RWMutex

	proxy           proxy.Inbound
	hub             *udp.Hub
	address         net.Address
	port            net.Port
	tag             string
	stream          *internet.MemoryStreamConfig
	dispatcher      routing.Dispatcher
	sniffingRequest session.SniffingRequest
	uplinkCounter   stats.Counter
	downlinkCounter stats.Counter

	checkerMu  sync.Mutex
	checker    *task.Periodic
	activeConn map[connID]*udpConn
	lifecycle  workerLifecycle
	closeOnce  sync.Once
	closeErr   error

	ctx  context.Context
	cone bool
}

func (w *udpWorker) getConnection(id connID) (*udpConn, bool) {
	w.Lock()
	defer w.Unlock()

	if w.activeConn == nil {
		return nil, false
	}
	if conn, found := w.activeConn[id]; found && !conn.done.Done() {
		conn.updateActivity()
		return conn, true
	}

	pReader, pWriter := pipe.New(pipe.DiscardOverflow(), pipe.WithSizeLimit(16*1024))
	// Publish cancellation together with the connection, before cleanup can see it.
	ctx, cancel := context.WithCancel(nonNilContext(w.ctx))
	conn := &udpConn{
		ctx:    ctx,
		cancel: cancel,
		reader: pReader,
		writer: pWriter,
		output: func(b []byte) (int, error) {
			return w.hub.WriteTo(b, id.src)
		},
		remote: &net.UDPAddr{
			IP:   id.src.Address.IP(),
			Port: int(id.src.Port),
		},
		local: &net.UDPAddr{
			IP:   w.address.IP(),
			Port: int(w.port),
		},
		done:     done.New(),
		uplink:   w.uplinkCounter,
		downlink: w.downlinkCounter,
	}
	w.activeConn[id] = conn

	conn.updateActivity()
	return conn, false
}

func (w *udpWorker) callback(b *buf.Buffer, source net.Destination, originalDest net.Destination) {
	id := connID{
		src: source,
	}
	if originalDest.IsValid() {
		if !w.cone {
			id.dest = originalDest
		}
		b.UDP = &originalDest
	}
	conn, existing := w.getConnection(id)
	if conn == nil {
		b.Release()
		return
	}

	// payload will be discarded in pipe is full.
	conn.writer.WriteMultiBuffer(buf.MultiBuffer{b})

	if !existing {
		// Start may synchronously call clean, so do not hold the map lock here.
		w.checkerMu.Lock()
		if w.checker == nil {
			w.checkerMu.Unlock()
			return
		}
		common.Must(w.checker.Start())
		w.checkerMu.Unlock()

		go func() {
			sid := session.NewID()
			ctx := c.ContextWithID(conn.ctx, sid)

			outbounds := []*session.Outbound{{}}
			if originalDest.IsValid() {
				outbounds[0].Target = originalDest
			}
			ctx = session.ContextWithOutbounds(ctx, outbounds)
			local := net.DestinationFromAddr(w.hub.Addr())
			if local.Address == net.AnyIP || local.Address == net.AnyIPv6 {
				if source.Address.Family().IsIPv4() {
					local.Address = net.AnyIP
				} else if source.Address.Family().IsIPv6() {
					local.Address = net.AnyIPv6
				}
			}

			ctx = session.ContextWithInbound(ctx, &session.Inbound{
				Source:  source,
				Local:   local, // Due to some limitations, in UDP connections, localIP is always equal to listen interface IP
				Gateway: net.UDPDestination(w.address, w.port),
				Tag:     w.tag,
			})
			content := new(session.Content)
			content.SniffingRequest = w.sniffingRequest
			ctx = session.ContextWithContent(ctx, content)
			if err := w.proxy.Process(ctx, net.Network_UDP, conn, w.dispatcher); err != nil {
				logProcessError(ctx, err)
			}
			conn.Close()
			w.removeConn(id, conn)
		}()
	}
}

func (w *udpWorker) removeConn(id connID, conn *udpConn) {
	w.Lock()
	// The same tuple may already refer to a replacement session.
	if w.activeConn[id] == conn {
		delete(w.activeConn, id)
	}
	w.Unlock()
}

func (w *udpWorker) handlePackets() {
	receive := w.hub.Receive()
	for payload := range receive {
		w.callback(payload.Payload, payload.Source, payload.Target)
	}
}

func (w *udpWorker) clean() error {
	nowSec := time.Now().Unix()
	w.Lock()
	defer w.Unlock()

	if len(w.activeConn) == 0 {
		return errors.New("no more connections. stopping...")
	}

	for addr, conn := range w.activeConn {
		if nowSec-atomic.LoadInt64(&conn.lastActivityTime) > 2*60 {
			delete(w.activeConn, addr)
			conn.Close()
		}
	}

	if len(w.activeConn) == 0 {
		w.activeConn = make(map[connID]*udpConn, 16)
	}

	return nil
}

func (w *udpWorker) Start() error {
	return w.lifecycle.start(w.ctx, w.listen)
}

func (w *udpWorker) listen() error {
	if w.address == nil || handlers.IsNil(w.proxy) {
		return errors.New("missing UDP worker address or proxy")
	}
	stream := w.stream
	if stream == nil {
		stream = &internet.MemoryStreamConfig{}
	}
	h, err := udp.ListenUDP(context.Background(), w.address, w.port, stream, udp.HubCapacity(256))
	if err != nil {
		return err
	}

	w.cone, _ = nonNilContext(w.ctx).Value("cone").(bool)
	// ListenUDP resolves localhost internally. Keep the session address in sync.
	if w.address == net.LocalHostDomain {
		w.address = net.LocalHostIP
	}
	w.hub = h
	w.checker = &task.Periodic{
		Interval: time.Minute,
		Execute:  w.clean,
	}
	w.Lock()
	w.activeConn = make(map[connID]*udpConn, 16)
	w.Unlock()
	go w.handlePackets()
	return nil
}

func (w *udpWorker) closeWorker() error {
	w.closeOnce.Do(func() { w.closeErr = w.closeResources() })
	return w.closeErr
}

func (w *udpWorker) closeResources() error {
	err := w.StopAccepting()
	w.checkerMu.Lock()
	checker := w.checker
	w.checker = nil
	w.checkerMu.Unlock()
	if checker != nil {
		err = errors.Combine(err, checker.Close())
	}

	w.Lock()
	conns := w.activeConn
	w.activeConn = nil
	w.Unlock()
	for _, conn := range conns {
		conn.Close()
	}
	return err
}

func (w *udpWorker) StopAccepting() error {
	return w.lifecycle.stop(w.ctx, func() error {
		if w.hub != nil {
			return w.hub.Close()
		}
		return nil
	})
}

func (w *udpWorker) Port() net.Port {
	return w.port
}

func (w *udpWorker) Proxy() proxy.Inbound {
	return w.proxy
}

type dsWorker struct {
	address         net.Address
	proxy           proxy.Inbound
	stream          *internet.MemoryStreamConfig
	tag             string
	dispatcher      routing.Dispatcher
	sniffingRequest session.SniffingRequest
	uplinkCounter   stats.Counter
	downlinkCounter stats.Counter

	lifecycle workerLifecycle
	hub       internet.Listener

	ctx context.Context
}

func (w *dsWorker) callback(conn stat.Connection) {
	ctx, cancel := context.WithCancel(nonNilContext(w.ctx))
	sid := session.NewID()
	ctx = c.ContextWithID(ctx, sid)

	if w.uplinkCounter != nil || w.downlinkCounter != nil {
		conn = &stat.CounterConnection{
			Connection:   conn,
			ReadCounter:  w.uplinkCounter,
			WriteCounter: w.downlinkCounter,
		}
	}
	ctx = session.ContextWithInbound(ctx, &session.Inbound{
		Source:  net.DestinationFromAddr(conn.RemoteAddr()),
		Local:   net.DestinationFromAddr(conn.LocalAddr()),
		Gateway: net.UnixDestination(w.address),
		Tag:     w.tag,
		Conn:    conn,
	})

	content := new(session.Content)
	content.SniffingRequest = w.sniffingRequest
	ctx = session.ContextWithContent(ctx, content)

	if err := w.proxy.Process(ctx, net.Network_UNIX, conn, w.dispatcher); err != nil {
		logProcessError(ctx, err)
	}
	cancel()
	if err := conn.Close(); err != nil {
		errors.LogInfoInner(ctx, err, "failed to close connection")
	}
}

func (w *dsWorker) Proxy() proxy.Inbound {
	return w.proxy
}

func (w *dsWorker) Port() net.Port {
	return net.Port(0)
}

func (w *dsWorker) Start() error {
	return w.lifecycle.start(w.ctx, w.listen)
}

func (w *dsWorker) listen() error {
	if w.address == nil || !w.address.Family().IsDomain() || handlers.IsNil(w.proxy) {
		return errors.New("missing Unix worker path or proxy")
	}
	ctx := context.Background()
	hub, err := internet.ListenUnix(ctx, w.address, w.stream, func(conn stat.Connection) {
		go w.callback(conn)
	})
	if err != nil {
		return errors.New("failed to listen Unix Domain Socket on ", w.address).Base(err)
	}
	w.hub = hub
	return nil
}

func (w *dsWorker) closeWorker() error {
	return w.StopAccepting()
}

func (w *dsWorker) StopAccepting() error {
	return w.lifecycle.stop(w.ctx, func() error { return common.Close(w.hub) })
}

func IsLocal(ip net.IP) bool {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return false
	}
	for _, addr := range addrs {
		if ipnet, ok := addr.(*net.IPNet); ok {
			if ipnet.IP.Equal(ip) {
				return true
			}
		}
	}
	return false
}
