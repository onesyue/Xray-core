package masque

import (
	"context"
	"net/netip"
	"sync"
	"sync/atomic"

	"github.com/xtls/xray-core/common/errors"
)

// DiagnosticSnapshot aggregates the clients and servers created with one
// diagnostics context. Dual-stack tunnels count once but lease two addresses.
type DiagnosticSnapshot struct {
	LeasedAddresses     int64
	PoolExhaustions     uint64
	ActiveClientTunnels int64
	ClientDialErrors    uint64
	RunningServers      int64
	ActiveServerTunnels int64
	InvalidPackets      uint64
}

type diagnosticKey struct{}

type diagnostics struct {
	leases, clientTunnels, servers, serverTunnels atomic.Int64
	exhaustions, dialErrors, invalidPackets       atomic.Uint64
}

// WithDiagnostics enables numeric counters for NewClient and NewServer in ctx
// and its descendants. No addresses, users or packet contents are retained.
func WithDiagnostics(ctx context.Context) (context.Context, func() DiagnosticSnapshot) {
	d := new(diagnostics)
	return context.WithValue(ctx, diagnosticKey{}, d), func() DiagnosticSnapshot {
		return DiagnosticSnapshot{
			LeasedAddresses:     d.leases.Load(),
			PoolExhaustions:     d.exhaustions.Load(),
			ActiveClientTunnels: d.clientTunnels.Load(),
			ClientDialErrors:    d.dialErrors.Load(),
			RunningServers:      d.servers.Load(),
			ActiveServerTunnels: d.serverTunnels.Load(),
			InvalidPackets:      d.invalidPackets.Load(),
		}
	}
}

func diagnosticsFromContext(ctx context.Context) *diagnostics {
	d, _ := ctx.Value(diagnosticKey{}).(*diagnostics)
	return d
}

type addressPool struct {
	diagnostics *diagnostics
	mu          sync.Mutex
	prefix      netip.Prefix
	server      netip.Addr
	first       netip.Addr
	last        netip.Addr
	next        netip.Addr
	used        map[netip.Addr]struct{}
}

func newAddressPool(address netip.Prefix) (*addressPool, error) {
	server := address.Addr()
	if !address.IsValid() || server.Is4In6() || server.Zone() != "" {
		return nil, errors.New("invalid address ", address)
	}
	prefix := address.Masked()
	last := lastAddr(prefix)
	if server == prefix.Addr() || server.Is4() && server == last {
		return nil, errors.New("address ", address, " is not a host address")
	}
	if server.Is4() {
		last = last.Prev()
	}
	first := prefix.Addr().Next()
	if first == last {
		return nil, errors.New("address ", address, " leaves no addresses to assign")
	}
	return &addressPool{
		prefix: prefix,
		server: server,
		first:  first,
		last:   last,
		next:   first,
		used:   make(map[netip.Addr]struct{}),
	}, nil
}

func lastAddr(prefix netip.Prefix) netip.Addr {
	b := prefix.Addr().AsSlice()
	for i := prefix.Bits(); i < len(b)*8; i++ {
		b[i/8] |= 1 << (7 - i%8)
	}
	addr, _ := netip.AddrFromSlice(b)
	return addr
}

func (p *addressPool) allocate() (netip.Addr, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for addr := p.next; ; {
		next := addr.Next()
		if addr == p.last {
			next = p.first
		}
		if _, found := p.used[addr]; !found && addr != p.server {
			p.used[addr] = struct{}{}
			p.next = next
			if d := p.diagnostics; d != nil {
				d.leases.Add(1)
			}
			return addr, true
		}
		if next == p.next {
			if d := p.diagnostics; d != nil {
				d.exhaustions.Add(1)
			}
			return netip.Addr{}, false
		}
		addr = next
	}
}

func (p *addressPool) release(addr netip.Addr) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if d := p.diagnostics; d != nil {
		if _, ok := p.used[addr]; ok {
			d.leases.Add(-1)
		}
	}
	delete(p.used, addr)
}
