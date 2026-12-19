package dokodemo

import (
	"context"
	"io"
	"slices"
	"strings"
	"sync"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet/stat"
	"github.com/xtls/xray-core/transport/internet/tls"
)

func init() {
	common.Must(common.RegisterConfig((*Config)(nil), func(ctx context.Context, config interface{}) (interface{}, error) {
		d := new(DokodemoDoor)
		err := core.RequireFeatures(ctx, func(pm policy.Manager) error {
			return d.Init(config.(*Config), pm, session.SockoptFromContext(ctx))
		})
		return d, err
	}))
}

type DokodemoDoor struct {
	policyManager  policy.Manager
	config         *Config
	rewriteAddress net.Address
	rewritePort    net.Port
	portMap        map[string]string
	sockopt        *session.Sockopt
}

// Init initializes the DokodemoDoor instance with necessary parameters.
func (d *DokodemoDoor) Init(config *Config, pm policy.Manager, sockopt *session.Sockopt) error {
	if len(config.AllowedNetworks) == 0 {
		return errors.New("no network specified")
	}
	d.config = config
	d.rewriteAddress = config.GetPredefinedAddress()
	d.rewritePort = net.Port(config.RewritePort)
	d.portMap = config.PortMap
	d.policyManager = pm
	d.sockopt = sockopt

	return nil
}

// Network implements proxy.Inbound.
func (d *DokodemoDoor) Network() []net.Network {
	networks := slices.Clone(d.config.AllowedNetworks)
	if slices.Contains(networks, net.Network_TCP) {
		return append(networks, net.Network_UNIX)
	}
	return networks
}

func (d *DokodemoDoor) policy() policy.Session {
	config := d.config
	p := d.policyManager.ForLevel(config.UserLevel)
	return p
}

// Process implements proxy.Inbound.
func (d *DokodemoDoor) Process(ctx context.Context, network net.Network, conn stat.Connection, dispatcher routing.Dispatcher) (result error) {
	counters := diagnosticsFrom(ctx)
	valid := false
	defer func() { counters.finish(valid, result) }()

	errors.LogDebug(ctx, "processing connection from: ", conn.RemoteAddr())
	// forward to TCP if from UNIX
	if network == net.Network_UNIX {
		network = net.Network_TCP
	}
	dest := net.Destination{
		Network: network,
		Address: d.rewriteAddress,
		Port:    d.rewritePort,
	}

	if !d.config.FollowRedirect {
		host, port, err := net.SplitHostPort(conn.LocalAddr().String())
		if dest.Address == nil {
			if err != nil {
				dest.Address = net.DomainAddress("localhost")
			} else {
				if strings.Contains(host, ".") {
					dest.Address = net.LocalHostIP
				} else {
					dest.Address = net.LocalHostIPv6
				}
			}
		}
		if dest.Port == 0 && port != "" {
			dest.Port, err = net.PortFromString(port)
			if err != nil {
				return err
			}
		}
		if d.portMap != nil && d.portMap[port] != "" {
			h, p, _ := net.SplitHostPort(d.portMap[port])
			if len(h) > 0 {
				dest.Address = net.ParseAddress(h)
			}
			if len(p) > 0 {
				dest.Port, err = net.PortFromString(p)
				if err != nil {
					return err
				}
			}
		}
	}

	destinationOverridden := false
	if d.config.FollowRedirect {
		outbounds := session.OutboundsFromContext(ctx)
		if len(outbounds) > 0 {
			ob := outbounds[len(outbounds)-1]
			if ob.Target.IsValid() {
				dest = ob.Target
				destinationOverridden = true
			}
		}
		iConn := stat.TryUnwrapStatsConn(conn)
		if tlsConn, ok := iConn.(tls.Interface); ok && !destinationOverridden {
			if serverName := tlsConn.HandshakeContextServerName(ctx); serverName != "" {
				dest.Address = net.DomainAddress(serverName)
				destinationOverridden = true
				ctx = session.ContextWithMitmServerName(ctx, serverName)
			}
			if tlsConn.NegotiatedProtocol() != "h2" {
				ctx = session.ContextWithMitmAlpn11(ctx, true)
			}
		}
	}
	if !dest.IsValid() || dest.Address == nil {
		return errors.New("unable to get destination")
	}

	valid = true
	inbound := session.InboundFromContext(ctx)
	inbound.Name = "dokodemo-door"
	inbound.CanSpliceCopy = 1
	inbound.User = &protocol.MemoryUser{
		Level: d.config.UserLevel,
	}

	ctx = log.ContextWithAccessMessage(ctx, &log.AccessMessage{
		From:   conn.RemoteAddr(),
		To:     dest,
		Status: log.AccessAccepted,
		Reason: "",
	})
	errors.LogInfo(ctx, "received request for ", conn.RemoteAddr())

	var reader buf.Reader
	if dest.Network == net.Network_TCP {
		reader = buf.NewReader(conn)
	} else {
		reader = buf.NewPacketReader(conn)
	}

	var writer buf.Writer
	if network == net.Network_TCP {
		writer = buf.NewWriter(conn)
	} else {
		// if we are in TPROXY mode, use linux's udp forging functionality
		if !destinationOverridden {
			writer = &buf.SequentialWriter{Writer: conn}
		} else {
			back, ok := conn.RemoteAddr().(*net.UDPAddr)
			if !ok || back == nil {
				return errors.New("无效的 UDP 返回地址")
			}
			if !dest.Address.Family().IsIP() {
				if len(back.IP) == 4 {
					dest.Address = net.AnyIP
				} else {
					dest.Address = net.AnyIPv6
				}
			}
			addr := &net.UDPAddr{
				IP:   dest.Address.IP(),
				Port: int(dest.Port),
			}
			var mark int
			if d.sockopt != nil {
				mark = int(d.sockopt.Mark)
			}
			pConn, err := FakeUDP(addr, mark)
			if err != nil {
				return err
			}
			packets := NewPacketWriter(pConn, &dest, mark, back).(*PacketWriter)
			packets.counters = counters
			defer packets.Close()
			writer = packets
		}
	}

	if err := dispatcher.DispatchLink(
		ctx, dest, &transport.Link{
			Reader: reader,
			Writer: writer,
		},
	); err != nil {
		return errors.New("failed to dispatch request").Base(err)
	}
	return nil // Unlike Dispatch(), DispatchLink() will not return until the outbound finishes Process()
}

func NewPacketWriter(conn net.PacketConn, d *net.Destination, mark int, back *net.UDPAddr) buf.Writer {
	return &PacketWriter{
		primary: *d,
		conns:   map[net.Destination]*packetSocket{*d: {conn}},
		mark:    mark,
		back:    back,
	}
}

// A socket may be replaced while a write is in flight. Use the entry's
// identity to prevent a stale failure from closing its replacement.
type packetSocket struct{ net.PacketConn }

type PacketWriter struct {
	mu       sync.Mutex
	primary  net.Destination
	conns    map[net.Destination]*packetSocket
	mark     int
	back     *net.UDPAddr
	counters *diagnostics
}

func (w *PacketWriter) socket(dest net.Destination) (*packetSocket, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.conns == nil {
		return nil, io.ErrClosedPipe
	}
	if c := w.conns[dest]; c != nil {
		return c, nil
	}
	conn, err := FakeUDP(&net.UDPAddr{IP: dest.Address.IP(), Port: int(dest.Port)}, w.mark)
	if err != nil {
		return nil, err
	}
	c := &packetSocket{conn}
	w.conns[dest] = c
	return c, nil
}

func (w *PacketWriter) discard(dest net.Destination, c *packetSocket) {
	w.mu.Lock()
	if w.conns[dest] != c {
		w.mu.Unlock()
		return
	}
	delete(w.conns, dest)
	w.mu.Unlock()
	c.Close()
}

func (w *PacketWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	defer buf.ReleaseMulti(mb)
	for i, b := range mb {
		if b == nil || (b.UDP != nil && b.UDP.Address == nil) {
			w.counters.packets(false, len(mb)-i)
			return io.ErrUnexpectedEOF
		}
		dest := w.primary
		redirect := b.UDP != nil && b.UDP.Address.Family().IsIP()
		if redirect {
			dest = *b.UDP
		}
		c, err := w.socket(dest)
		if err != nil {
			if err == io.ErrClosedPipe || !redirect {
				w.counters.packets(false, len(mb)-i)
				return err
			}
			w.counters.packets(false, 1)
			continue
		}

		// Close must be able to unblock a pending WriteTo.
		n, err := c.WriteTo(b.Bytes(), w.back)
		if err == nil && n != int(b.Len()) {
			err = io.ErrShortWrite
		}
		if err == nil {
			w.counters.packets(true, 1)
			continue
		}
		if !redirect {
			w.counters.packets(false, len(mb)-i)
			return err
		}
		w.counters.packets(false, 1)
		w.discard(dest, c)
	}
	return nil
}

func (w *PacketWriter) Close() error {
	w.mu.Lock()
	conns := w.conns
	w.conns = nil
	w.mu.Unlock()
	for _, conn := range conns {
		conn.Close()
	}
	return nil
}
