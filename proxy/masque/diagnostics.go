package masque

import (
	"fmt"
	"strings"
)

// DiagnosticSummary counts registered tunnels without waiting for a pending dial
// or accessing the server, credentials, or the last dial error.
func (c *Client) DiagnosticSummary() string {
	if c == nil {
		return "masque client=nil"
	}
	c.tunnelsMu.Lock()
	count, closed := len(c.tunnels), c.tunnels == nil
	c.tunnelsMu.Unlock()
	return fmt.Sprintf("masque client tunnels=%d closed=%t", count, closed)
}

// DiagnosticSummary samples the server and each pool independently. A route is
// one registered address. Leases can also be held while accepting a tunnel.
func (s *Server) DiagnosticSummary() string {
	if s == nil {
		return "masque server=nil"
	}
	s.mu.RLock()
	started, closed, routes := s.started, s.closed, len(s.tunnels)
	s.mu.RUnlock()

	var summary strings.Builder
	fmt.Fprintf(&summary, "masque server started=%t closed=%t routes=%d", started, closed, routes)
	for _, p := range s.pools {
		fmt.Fprintf(&summary, " [%s]", p.DiagnosticSummary())
	}
	return summary.String()
}

// DiagnosticSummary reports occupancy without scanning addresses or changing
// the allocation cursor. The network and server are reserved for both families.
func (p *addressPool) DiagnosticSummary() string {
	if p == nil || !p.prefix.IsValid() {
		return "pool=unavailable"
	}
	p.mu.Lock()
	used := len(p.used)
	p.mu.Unlock()

	family, reserved := "ipv6", uint64(2)
	if p.server.Is4() {
		family, reserved = "ipv4", 3 // IPv4 also reserves the broadcast address.
	}
	hostBits := p.server.BitLen() - p.prefix.Bits()
	// A Go map cannot exhaust an address space with 64 or more host bits.
	exhausted := hostBits < 64 && uint64(used)+reserved == uint64(1)<<hostBits
	return fmt.Sprintf("%s used=%d exhausted=%t", family, used, exhausted)
}
