package internet

import (
	"context"
	go_errors "errors"
	stdnet "net"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/dns"
	"github.com/xtls/xray-core/features/outbound"
)

var (
	Controllers           []func(network, address string, c syscall.RawConn) error
	ControllersLock       sync.Mutex
	effectiveSystemDialer SystemDialer = &DefaultSystemDialer{}
)

type SystemDialer interface {
	Dial(ctx context.Context, source net.Address, destination net.Destination, sockopt *SocketConfig) (net.Conn, error)
	DestIpAddress() net.IP
}

// UDPDestinationResolver is an optional interface implemented by a SystemDialer
// (or internet.Dialer) to resolve and validate per-packet UDP destinations
// (such as VLESS XUDP multi-destination datagrams) through the embedder's DNS
// cache and egress destination policy before sending packets on the wire.
type UDPDestinationResolver interface {
	ResolveUDPDestination(ctx context.Context, dest net.Destination) (*stdnet.UDPAddr, error)
}

// EffectiveUDPDestinationResolver returns the active SystemDialer if it
// implements UDPDestinationResolver, or nil otherwise.
func EffectiveUDPDestinationResolver() UDPDestinationResolver {
	r, _ := effectiveSystemDialer.(UDPDestinationResolver)
	return r
}

type preConnectAddrValidatorKey struct{}

// PreConnectAddrValidator inspects a resolved target IP and port right before
// DefaultSystemDialer connects a TCP socket or opens a UDP socket. Returning a
// non-nil error aborts the dial before any packet is sent on the wire.
type PreConnectAddrValidator func(network net.Network, ip net.IP, port net.Port) error

// ContextWithPreConnectAddrValidator attaches a pre-connect destination validator to ctx.
func ContextWithPreConnectAddrValidator(ctx context.Context, fn PreConnectAddrValidator) context.Context {
	if fn == nil {
		return ctx
	}
	return context.WithValue(ctx, preConnectAddrValidatorKey{}, fn)
}

// PreConnectAddrValidatorFromContext extracts a pre-connect destination validator from ctx.
func PreConnectAddrValidatorFromContext(ctx context.Context) PreConnectAddrValidator {
	if ctx == nil {
		return nil
	}
	fn, _ := ctx.Value(preConnectAddrValidatorKey{}).(PreConnectAddrValidator)
	return fn
}

type DefaultSystemDialer struct {
	dns dns.Client
	obm outbound.Manager
}

func resolveSrcAddr(network net.Network, src net.Address) net.Addr {
	if src == nil || src == net.AnyIP {
		return nil
	}

	if network == net.Network_TCP {
		return &net.TCPAddr{
			IP:   src.IP(),
			Port: 0,
		}
	}

	return &net.UDPAddr{
		IP:   src.IP(),
		Port: 0,
	}
}

func resolveUDPAddr(ctx context.Context, src net.Address, dest net.Destination) (*net.UDPAddr, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if dest.Address.Family().IsIP() {
		return &net.UDPAddr{IP: dest.Address.IP(), Port: int(dest.Port)}, nil
	}
	addrs, err := stdnet.DefaultResolver.LookupIPAddr(ctx, dest.Address.Domain())
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if err != nil {
		return nil, err
	}
	// Preserve ResolveUDPAddr's IPv4 preference unless bound to a family.
	return selectUDPAddr(src, addrs, dest.Port)
}

func selectUDPAddr(src net.Address, addrs []net.IPAddr, port net.Port) (*net.UDPAddr, error) {
	var first *net.UDPAddr
	for _, addr := range addrs {
		v4 := addr.IP.To4() != nil
		if !v4 && len(addr.IP) != net.IPv6len {
			continue
		}
		if src != nil && src != net.AnyIP && src.Family().IsIPv4() != v4 {
			continue
		}
		if first == nil || v4 {
			first = &net.UDPAddr{IP: addr.IP, Zone: addr.Zone, Port: int(port)}
		}
		if v4 {
			break
		}
	}
	if first == nil {
		return nil, dns.ErrEmptyResponse
	}
	return first, nil
}

func (d *DefaultSystemDialer) Dial(ctx context.Context, src net.Address, dest net.Destination, sockopt *SocketConfig) (net.Conn, error) {
	errors.LogDebug(ctx, "dialing to "+dest.String())

	// Do not hold the registration lock across user callbacks or network I/O.
	ControllersLock.Lock()
	controllers := slices.Clone(Controllers)
	ControllersLock.Unlock()

	validator := PreConnectAddrValidatorFromContext(ctx)
	if dest.Network == net.Network_UDP {
		destAddr, err := resolveUDPAddr(ctx, src, dest)
		if err != nil {
			return nil, err
		}
		if validator != nil {
			if err := validator(net.Network_UDP, destAddr.IP, net.Port(destAddr.Port)); err != nil {
				return nil, err
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		srcAddr := resolveSrcAddr(net.Network_UDP, src)
		if srcAddr == nil {
			// some OS don't support mapped IPv4 dual stack
			// and need to select 0.0.0.0 or [::] manually based on the destination
			wildcard := net.AnyIP.IP()
			if destAddr.IP.To4() == nil {
				wildcard = net.AnyIPv6.IP()
			}
			srcAddr = &net.UDPAddr{
				IP:   wildcard,
				Port: 0,
			}
		}
		var lc net.ListenConfig
		if sockopt != nil || len(controllers) > 0 {
			lc.Control = func(network, _ string, c syscall.RawConn) error {
				// ListenPacket supplies a local address; dialer controllers need the destination.
				for _, ctl := range controllers {
					if err := ctl(network, destAddr.String(), c); err != nil {
						return errors.New("failed to apply external controller").Base(err)
					}
				}
				if sockopt != nil {
					var sockErr, controlErr error
					controlErr = c.Control(func(fd uintptr) {
						if sockErr = applyOutboundSocketOptions(network, destAddr.String(), fd, sockopt); sockErr != nil {
							errors.LogInfoInner(ctx, sockErr, "failed to apply socket options")
						}
					})
					if _, ok := sockErr.(*BindError); ok {
						return sockErr
					}
					return controlErr
				}
				return nil
			}
		}
		packetConn, err := lc.ListenPacket(ctx, srcAddr.Network(), srcAddr.String())
		var bindErr *BindError
		if err != nil && runtime.GOOS == "windows" && go_errors.As(err, &bindErr) {
			// Keep dual-stack UDP when possible. If the interface cannot bind both
			// families, retry a socket that cannot send on the unbound family.
			network := "udp6"
			if destAddr.IP.To4() != nil {
				network = "udp4"
			}
			packetConn, err = lc.ListenPacket(ctx, network, srcAddr.String())
		}
		if err != nil {
			return nil, err
		}
		return &net.PacketConnWrapper{
			PacketConn: packetConn,
			Dest:       destAddr,
		}, nil
	}
	// Chrome defaults
	keepAliveConfig := net.KeepAliveConfig{
		Enable:   true,
		Idle:     45 * time.Second,
		Interval: 45 * time.Second,
		Count:    -1,
	}
	keepAlive := time.Duration(0)
	if sockopt != nil {
		idle, interval := sockopt.TcpKeepAliveIdle, sockopt.TcpKeepAliveInterval
		if (idle < 0 && interval > 0) || (idle > 0 && interval < 0) {
			return nil, errors.New("invalid TcpKeepAliveIdle or TcpKeepAliveInterval value: ", sockopt.TcpKeepAliveIdle, " ", sockopt.TcpKeepAliveInterval)
		}
		if sockopt.TcpKeepAliveIdle < 0 || sockopt.TcpKeepAliveInterval < 0 {
			keepAlive = -1
			keepAliveConfig.Enable = false
		}
		if sockopt.TcpKeepAliveIdle > 0 {
			keepAliveConfig.Idle = time.Duration(sockopt.TcpKeepAliveIdle) * time.Second
		}
		if sockopt.TcpKeepAliveInterval > 0 {
			keepAliveConfig.Interval = time.Duration(sockopt.TcpKeepAliveInterval) * time.Second
		}
	}
	dialer := &net.Dialer{
		Timeout:         time.Second * 16,
		FallbackDelay:   250 * time.Millisecond,
		LocalAddr:       resolveSrcAddr(dest.Network, src),
		KeepAlive:       keepAlive,
		KeepAliveConfig: keepAliveConfig,
	}

	if sockopt != nil || len(controllers) > 0 || validator != nil {
		if sockopt != nil && sockopt.TcpMptcp {
			dialer.SetMultipathTCP(true)
		}
		dialer.Control = func(network, address string, c syscall.RawConn) error {
			if validator != nil {
				if host, portStr, splitErr := net.SplitHostPort(address); splitErr == nil {
					if zoneIdx := strings.IndexByte(host, '%'); zoneIdx >= 0 {
						host = host[:zoneIdx]
					}
					if ip := net.ParseIP(host); ip != nil {
						if p, portErr := net.PortFromString(portStr); portErr == nil {
							if err := validator(net.Network_TCP, ip, p); err != nil {
								return err
							}
						}
					}
				}
			}
			for _, ctl := range controllers {
				if err := ctl(network, address, c); err != nil {
					return errors.New("failed to apply external controller").Base(err)
				}
			}
			if sockopt != nil {
				var sockErr, controlErr error
				controlErr = c.Control(func(fd uintptr) {
					if sockErr = applyOutboundSocketOptions(network, address, fd, sockopt); sockErr != nil {
						errors.LogInfoInner(ctx, sockErr, "failed to apply socket options")
					}
				})
				if _, ok := sockErr.(*BindError); ok {
					return sockErr
				}
				return controlErr
			}
			return nil
		}
	}

	conn, err := dialer.DialContext(ctx, dest.Network.SystemString(), dest.NetAddr())
	if err == nil {
		SetTCPQuickAck(conn)
	}
	return conn, err
}

func (d *DefaultSystemDialer) DestIpAddress() net.IP {
	return nil
}

type SystemDialerAdapter interface {
	Dial(network string, address string) (net.Conn, error)
}

type SimpleSystemDialer struct {
	adapter SystemDialerAdapter
}

func WithAdapter(dialer SystemDialerAdapter) SystemDialer {
	return &SimpleSystemDialer{
		adapter: dialer,
	}
}

func (v *SimpleSystemDialer) Dial(ctx context.Context, src net.Address, dest net.Destination, sockopt *SocketConfig) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var (
		conn net.Conn
		err  error
	)
	if d, ok := v.adapter.(interface {
		DialContext(context.Context, string, string) (net.Conn, error)
	}); ok {
		conn, err = d.DialContext(ctx, dest.Network.SystemString(), dest.NetAddr())
	} else {
		conn, err = v.adapter.Dial(dest.Network.SystemString(), dest.NetAddr())
	}
	if err == nil && dest.Network == net.Network_TCP {
		SetTCPQuickAck(conn)
	}
	return conn, err
}

func (d *SimpleSystemDialer) DestIpAddress() net.IP {
	return nil
}

// UseAlternativeSystemDialer replaces the current system dialer with a given one.
// Caller must ensure there is no race condition.
//
// xray:api:stable
func UseAlternativeSystemDialer(dialer SystemDialer) {
	if dialer == nil {
		dialer = &DefaultSystemDialer{}
	}
	effectiveSystemDialer = dialer
}

// RegisterDialerController adds a controller to the effective system dialer.
// The controller can be used to operate on file descriptors before they are put into use.
// It receives the network and resolved remote address, as in net.Dialer.Control.
// It only works when effective dialer is the default dialer.
//
// xray:api:beta
func RegisterDialerController(ctl func(network, address string, c syscall.RawConn) error) error {
	if ctl == nil {
		return errors.New("nil listener controller")
	}

	_, ok := effectiveSystemDialer.(*DefaultSystemDialer)
	if !ok {
		return errors.New("RegisterListenerController not supported in custom dialer")
	}

	ControllersLock.Lock()
	Controllers = append(Controllers, ctl)
	ControllersLock.Unlock()

	return nil
}

type FakePacketConn struct {
	net.Conn
}

func (c *FakePacketConn) ReadFrom(p []byte) (n int, addr net.Addr, err error) {
	n, err = c.Read(p)
	return n, &net.UDPAddr{IP: c.Conn.RemoteAddr().(*net.TCPAddr).IP, Port: c.Conn.RemoteAddr().(*net.TCPAddr).Port}, err
}

func (c *FakePacketConn) WriteTo(p []byte, _ net.Addr) (n int, err error) {
	return c.Write(p)
}

func (c *FakePacketConn) LocalAddr() net.Addr {
	return &net.UDPAddr{IP: []byte{0, 0, 0, 0}}
}
