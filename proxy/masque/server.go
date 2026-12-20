package masque

import (
	"context"
	"encoding/binary"
	go_errors "errors"
	"io"
	"math"
	stdnet "net"
	"net/http"
	"net/netip"
	"slices"
	"sync"

	"golang.zx2c4.com/wireguard/tun"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	c "github.com/xtls/xray-core/common/ctx"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/routing"
	xtun "github.com/xtls/xray-core/proxy/tun"
	"github.com/xtls/xray-core/proxy/wireguard"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet/masque"
	"github.com/xtls/xray-core/transport/internet/masque/connectip"
	"github.com/xtls/xray-core/transport/internet/stat"
)

const (
	authenticateHeader = `Basic realm="masque", charset="UTF-8"`
	tunnelQueueSize    = 512
)

type Server struct {
	diagnostics *diagnostics
	validator   *validator
	dispatcher  routing.Dispatcher
	ctx         context.Context
	tag         string
	sniffing    session.SniffingRequest
	mtu         int

	dev   tun.Device
	pools []*addressPool
	local []netip.Addr

	mu        sync.RWMutex
	tunnels   map[netip.Addr]*serverTunnel
	closed    bool
	started   bool
	closeOnce sync.Once
	closeErr  error
}

type serverTunnel struct {
	conn   stat.Connection
	ipConn *connectip.Conn
	user   *protocol.MemoryUser
	addrs  []netip.Addr
	queue  chan *buf.Buffer
	done   chan struct{}

	mu          sync.Mutex
	conns       map[net.Conn]struct{}
	connOnce    sync.Once
	releaseOnce sync.Once
}

func newServerTunnel(conn stat.Connection, user *protocol.MemoryUser) *serverTunnel {
	return &serverTunnel{
		conn:  conn,
		user:  user,
		queue: make(chan *buf.Buffer, tunnelQueueSize),
		done:  make(chan struct{}),
		conns: make(map[net.Conn]struct{}),
	}
}

func (t *serverTunnel) send(b *buf.Buffer) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.conns == nil {
		return false
	}
	select {
	case t.queue <- b:
		return true
	default:
		return false
	}
}

func (t *serverTunnel) track(conn net.Conn) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.conns == nil {
		return false
	}
	t.conns[conn] = struct{}{}
	return true
}

func (t *serverTunnel) untrack(conn net.Conn) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	_, owned := t.conns[conn]
	delete(t.conns, conn)
	return owned
}

func (t *serverTunnel) closeConn() {
	t.connOnce.Do(func() {
		if t.conn != nil {
			_ = t.conn.Close()
		}
	})
}

func (t *serverTunnel) close() {
	t.mu.Lock()
	conns := t.conns
	if conns == nil {
		t.mu.Unlock()
		return
	}
	t.conns = nil
	close(t.done)
	t.mu.Unlock()
	t.closeConn()
	for conn := range conns {
		conn.Close()
	}
	// No new send can succeed. The writer may already own one buffer.
	for {
		select {
		case b := <-t.queue:
			b.Release()
		default:
			return
		}
	}
}

func NewServer(ctx context.Context, config *ServerConfig) (*Server, error) {
	if config == nil {
		return nil, errors.New("missing MASQUE server config")
	}
	if config.Mtu != 0 && (config.Mtu < 1280 || config.Mtu > math.MaxUint16) {
		return nil, errors.New("invalid MASQUE MTU")
	}
	if _, err := transportSettings(ctx); err != nil {
		return nil, err
	}
	dispatcher, ok := core.FromContext(ctx).GetFeature(routing.DispatcherType()).(routing.Dispatcher)
	if !ok {
		return nil, errors.New("missing MASQUE dispatcher")
	}

	users := newValidator()
	for _, user := range config.Users {
		u, err := user.ToMemoryUser()
		if err != nil {
			return nil, errors.New("failed to get MASQUE user").Base(err)
		}
		if err := users.add(u); err != nil {
			return nil, errors.New("failed to add user").Base(err)
		}
	}

	d := diagnosticsFromContext(ctx)
	var pools []*addressPool
	var local []netip.Addr
	for _, s := range config.Address {
		prefix, err := netip.ParsePrefix(s)
		if err != nil {
			return nil, errors.New("invalid address ", s).Base(err)
		}
		if slices.ContainsFunc(local, func(addr netip.Addr) bool { return addr.Is4() == prefix.Addr().Is4() }) {
			return nil, errors.New("only one address per IP family is supported")
		}
		pool, err := newAddressPool(prefix)
		if err != nil {
			return nil, err
		}
		pool.diagnostics = d
		pools = append(pools, pool)
		local = append(local, prefix.Addr())
	}
	if len(pools) == 0 {
		return nil, errors.New("no address to assign")
	}

	mtu := int(config.Mtu)
	if mtu == 0 {
		mtu = masque.MinPacketSize
	}
	s := &Server{
		validator:   users,
		diagnostics: d,
		dispatcher:  dispatcher,
		ctx:         core.ToBackgroundDetachedContext(ctx),
		mtu:         mtu,
		pools:       pools,
		local:       local,
		tunnels:     make(map[netip.Addr]*serverTunnel),
	}
	if inbound := session.InboundFromContext(ctx); inbound != nil {
		s.tag = inbound.Tag
	}
	if content := session.ContentFromContext(ctx); content != nil {
		s.sniffing = content.SniffingRequest
	}
	dev, _, err := wireguard.CreateNetTUN(local, nil, mtu, s)
	if err != nil {
		return nil, err
	}
	s.dev = dev
	return s, nil
}

func (s *Server) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return io.ErrClosedPipe
	}
	if s.started {
		return nil
	}
	if s.dev == nil {
		return errors.New("missing MASQUE device")
	}
	s.started = true
	if d := s.diagnostics; d != nil {
		d.servers.Add(1)
	}
	go s.readFromStack()
	return nil
}

func (s *Server) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		if d := s.diagnostics; d != nil && s.started {
			d.servers.Add(-1)
		}
		var tunnels []*serverTunnel
		for addr, t := range s.tunnels {
			if addr == t.addrs[0] {
				tunnels = append(tunnels, t)
			}
		}
		s.mu.Unlock()
		for _, t := range tunnels {
			s.release(t)
		}
		if s.dev != nil {
			s.closeErr = s.dev.Close()
		}
	})
	return s.closeErr
}

func (s *Server) AddUser(ctx context.Context, user *protocol.MemoryUser) error {
	return s.validator.add(user)
}

func (s *Server) RemoveUser(ctx context.Context, email string) error {
	user, err := s.validator.delByEmail(email)
	if err != nil {
		return err
	}
	s.mu.RLock()
	var tunnels []*serverTunnel
	for addr, t := range s.tunnels {
		if t.user == user && addr == t.addrs[0] {
			tunnels = append(tunnels, t)
		}
	}
	s.mu.RUnlock()
	for _, t := range tunnels {
		// Process returns the lease once forwarding has stopped.
		t.closeConn()
	}
	return nil
}

func (s *Server) GetUser(ctx context.Context, email string) *protocol.MemoryUser {
	return s.validator.getByEmail(email)
}

func (s *Server) GetUsers(ctx context.Context) []*protocol.MemoryUser {
	return s.validator.getAll()
}

func (s *Server) GetUsersCount(context.Context) int64 {
	return s.validator.count()
}

func (s *Server) Network() []net.Network {
	return []net.Network{net.Network_TCP}
}

func (s *Server) authenticate(r *http.Request) *protocol.MemoryUser {
	if len(r.Header.Values("Authorization")) != 1 {
		return nil
	}
	name, password, ok := r.BasicAuth()
	if !ok {
		return nil
	}
	return s.validator.get(name, password)
}

func (s *Server) Process(ctx context.Context, network net.Network, conn stat.Connection, dispatcher routing.Dispatcher) error {
	sconn, ok := stat.TryUnwrapStatsConn(conn).(*masque.ServerConn)
	if !ok || sconn == nil || sconn.Request() == nil {
		return errors.New("not a MASQUE connection")
	}
	inbound := session.InboundFromContext(ctx)
	if inbound == nil {
		return errors.New("missing MASQUE inbound")
	}
	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	if closed {
		return io.ErrClosedPipe
	}
	inbound.Name = "masque"
	inbound.CanSpliceCopy = 3

	user := s.authenticate(sconn.Request())
	if user == nil {
		sconn.Reject(http.StatusUnauthorized, http.Header{"WWW-Authenticate": {authenticateHeader}})
		log.Record(&log.AccessMessage{
			From:   conn.RemoteAddr(),
			To:     "",
			Status: log.AccessRejected,
			Reason: errors.New("invalid credentials"),
		})
		return errors.New("MASQUE: authentication failed")
	}
	inbound.User = user

	t := newServerTunnel(conn, user)
	for _, pool := range s.pools {
		if addr, ok := pool.allocate(); ok {
			t.addrs = append(t.addrs, addr)
		}
	}
	defer s.release(t)
	if len(t.addrs) == 0 {
		sconn.Reject(http.StatusServiceUnavailable, nil)
		return errors.New("MASQUE: no address left to assign")
	}

	ipConn, err := sconn.Accept()
	if err != nil {
		return errors.New("MASQUE: failed to accept the tunnel").Base(err)
	}
	t.ipConn = ipConn
	if !s.register(t) {
		return errors.New("MASQUE: server closed")
	}
	if !s.validator.contains(user) {
		return errors.New("MASQUE: user was removed")
	}
	go s.writeToTunnel(t)

	prefixes := make([]netip.Prefix, len(t.addrs))
	for i, addr := range t.addrs {
		prefixes[i] = netip.PrefixFrom(addr, addr.BitLen())
	}
	if err := ipConn.AssignAddresses(prefixes); err != nil {
		return err
	}
	if err := ipConn.AdvertiseRoute(fullRoutes(t.addrs)); err != nil {
		return err
	}
	go serveAddressRequests(t)

	ctx = log.ContextWithAccessMessage(ctx, &log.AccessMessage{
		From:   conn.RemoteAddr(),
		To:     "",
		Status: log.AccessAccepted,
		Email:  user.Email,
	})
	errors.LogInfo(ctx, "MASQUE: tunnel from ", inbound.Source, " assigned ", t.addrs)
	return s.readFromTunnel(t)
}

func fullRoutes(addrs []netip.Addr) []connectip.IPRoute {
	var routes []connectip.IPRoute
	if slices.ContainsFunc(addrs, netip.Addr.Is4) {
		routes = append(routes, connectip.IPRoute{StartIP: netip.IPv4Unspecified(), EndIP: netip.AddrFrom4([4]byte{255, 255, 255, 255})})
	}
	if slices.ContainsFunc(addrs, netip.Addr.Is6) {
		routes = append(routes, connectip.IPRoute{StartIP: netip.IPv6Unspecified(), EndIP: netip.AddrFrom16([16]byte{0: 0xff, 1: 0xff, 2: 0xff, 3: 0xff, 4: 0xff, 5: 0xff, 6: 0xff, 7: 0xff, 8: 0xff, 9: 0xff, 10: 0xff, 11: 0xff, 12: 0xff, 13: 0xff, 14: 0xff, 15: 0xff})})
	}
	return routes
}

func serveAddressRequests(t *serverTunnel) {
	for {
		req, err := t.ipConn.ReceiveAddressRequest(context.Background())
		if err != nil {
			return
		}
		assigned := make([]netip.Prefix, len(req.Prefixes))
		used := make(map[netip.Addr]bool)
		for i, requested := range req.Prefixes {
			for _, addr := range t.addrs {
				if addr.Is4() == requested.Addr().Is4() && !used[addr] {
					used[addr] = true
					assigned[i] = netip.PrefixFrom(addr, addr.BitLen())
					break
				}
			}
		}
		var additional []netip.Prefix
		for _, addr := range t.addrs {
			if !used[addr] {
				additional = append(additional, netip.PrefixFrom(addr, addr.BitLen()))
			}
		}
		if err := req.Respond(assigned, additional); err != nil {
			return
		}
	}
}

func (s *Server) register(t *serverTunnel) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || len(t.addrs) == 0 {
		return false
	}
	for _, addr := range t.addrs {
		if s.tunnels[addr] != nil {
			return false
		}
	}
	for _, addr := range t.addrs {
		s.tunnels[addr] = t
	}
	if d := s.diagnostics; d != nil {
		d.serverTunnels.Add(1)
	}
	return true
}

func (s *Server) release(t *serverTunnel) {
	// Shutdown and the returning Process may race. A second release could
	// otherwise free an address already leased to a replacement tunnel.
	t.releaseOnce.Do(func() {
		s.mu.Lock()
		registered := false
		for _, addr := range t.addrs {
			if s.tunnels[addr] == t {
				delete(s.tunnels, addr)
				registered = true
			}
		}
		if d := s.diagnostics; d != nil && registered {
			d.serverTunnels.Add(-1)
		}
		s.mu.Unlock()
		t.close()
		for _, addr := range t.addrs {
			for _, pool := range s.pools {
				if pool.prefix.Contains(addr) {
					pool.release(addr)
				}
			}
		}
	})
}

func (s *Server) lookup(addr netip.Addr) *serverTunnel {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.tunnels[addr]
}

func (s *Server) inPool(addr netip.Addr) bool {
	return slices.ContainsFunc(s.pools, func(pool *addressPool) bool { return pool.prefix.Contains(addr) })
}

func (s *Server) readFromTunnel(t *serverTunnel) error {
	b := make([]byte, 1<<16)
	for {
		n, err := t.conn.Read(b)
		if err != nil {
			if go_errors.Is(err, io.ErrShortBuffer) {
				continue
			}
			if go_errors.Is(err, stdnet.ErrClosed) || go_errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		dst, ok := s.destination(b, n)
		if !ok || dst.IsLinkLocalUnicast() || dst.IsMulticast() {
			continue
		}
		if other := s.lookup(dst); other != nil {
			if other != t {
				packet := buf.NewWithSize(int32(n))
				packet.Write(b[:n])
				if !other.send(packet) {
					packet.Release()
				}
			}
			continue
		}
		if s.inPool(dst) && !slices.Contains(s.local, dst) {
			continue
		}
		s.dev.Write([][]byte{b[:n]}, 0)
	}
}

func (s *Server) readFromStack() {
	defer func() { _ = s.Close() }()
	sizes := []int{0}
	var b *buf.Buffer
	for {
		if b == nil {
			b = buf.NewWithSize(int32(s.mtu))
		}
		b.Clear()
		n, err := s.dev.Read([][]byte{b.Extend(int32(s.mtu))}, sizes, 0)
		if err != nil {
			b.Release()
			return
		}
		if n != 1 {
			continue
		}
		dst, ok := s.destination(b.Bytes(), sizes[0])
		if !ok {
			continue
		}
		b.Resize(0, int32(sizes[0]))
		if t := s.lookup(dst); t != nil && t.send(b) {
			b = nil
		}
	}
}

func (s *Server) writeToTunnel(t *serverTunnel) {
	for {
		select {
		case b := <-t.queue:
			_, err := t.conn.Write(b.Bytes())
			b.Release()
			if ptb, ok := go_errors.AsType[*masque.PacketTooBigError](err); ok {
				s.dev.Write([][]byte{ptb.ICMP}, 0)
			}
		case <-t.done:
			return
		}
	}
}

func (s *Server) destination(b []byte, n int) (netip.Addr, bool) {
	if n > 0 && n <= len(b) {
		if addr, ok := packetDestination(b[:n]); ok {
			return addr, true
		}
	}
	if d := s.diagnostics; d != nil {
		d.invalidPackets.Add(1)
	}
	return netip.Addr{}, false
}

func packetDestination(packet []byte) (netip.Addr, bool) {
	if len(packet) == 0 {
		return netip.Addr{}, false
	}
	switch packet[0] >> 4 {
	case 4:
		headerLen := int(packet[0]&15) * 4
		if headerLen >= 20 && headerLen <= len(packet) && int(binary.BigEndian.Uint16(packet[2:])) == len(packet) {
			return netip.AddrFrom4([4]byte(packet[16:20])), true
		}
	case 6:
		if len(packet) >= 40 && 40+int(binary.BigEndian.Uint16(packet[4:])) == len(packet) {
			return netip.AddrFrom16([16]byte(packet[24:40])), true
		}
	}
	return netip.Addr{}, false
}

// HandleConnection implements tun.ConnectionHandler
func (s *Server) HandleConnection(conn net.Conn, dest net.Destination) {
	source := net.DestinationFromAddr(conn.RemoteAddr())
	addr, _ := netip.AddrFromSlice(source.Address.IP())
	t := s.lookup(addr.Unmap())
	if t == nil || !t.track(conn) {
		_ = conn.Close()
		errors.LogInfo(s.ctx, "MASQUE: no tunnel for ", source, " to ", dest)
		return
	}
	defer func() {
		if t.untrack(conn) {
			_ = conn.Close()
		}
	}()

	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	ctx = c.ContextWithID(ctx, session.NewID())
	inbound := session.Inbound{
		Name:          "masque",
		Tag:           s.tag,
		CanSpliceCopy: 3,
		Source:        source,
		User:          t.user,
	}
	ctx = session.ContextWithInbound(ctx, &inbound)
	ctx = session.ContextWithContent(ctx, &session.Content{
		SniffingRequest: s.sniffing,
	})
	ctx = session.SubContextFromMuxInbound(ctx)
	ctx = log.ContextWithAccessMessage(ctx, &log.AccessMessage{
		From:   source,
		To:     dest,
		Status: log.AccessAccepted,
		Email:  t.user.Email,
	})
	errors.LogInfo(ctx, "processing from ", source, " to ", dest)

	writer := buf.NewWriter(conn)
	if dest.Network == net.Network_TCP {
		writer = &xtun.TCPWriter{Writer: writer}
	}
	link := &transport.Link{
		Reader: &buf.TimeoutWrapperReader{Reader: buf.NewReader(conn)},
		Writer: writer,
	}
	if err := s.dispatcher.DispatchLink(ctx, dest, link); err != nil {
		errors.LogError(ctx, errors.New("connection closed").Base(err))
	}
}

func init() {
	common.Must(common.RegisterConfig((*ServerConfig)(nil), func(ctx context.Context, config interface{}) (interface{}, error) {
		return NewServer(ctx, config.(*ServerConfig))
	}))
}
