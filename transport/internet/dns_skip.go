package internet

import (
	"net/netip"
	"slices"
	"sync/atomic"
)

var skippedDNSServers atomic.Pointer[[]netip.Addr]

// SkipDNSServers has the queries Xray sends to the system's DNS servers on its
// own, like those of localdns, skip servers until it is called again. The DNS
// servers of a TUN are only meant for what goes through it: queried by Xray
// itself they lead back into it, or nowhere.
func SkipDNSServers(servers []netip.Addr) {
	skipped := make([]netip.Addr, 0, len(servers))
	for _, server := range servers {
		if server.IsValid() {
			skipped = append(skipped, server.Unmap())
		}
	}
	if len(skipped) == 0 {
		skippedDNSServers.Store(nil)
		return
	}
	skippedDNSServers.Store(&skipped)
}

// IsSkippedDNSServer reports whether address, a DNS server as host:port, is to
// be skipped, see SkipDNSServers.
func IsSkippedDNSServer(address string) bool {
	skipped := skippedDNSServers.Load()
	if skipped == nil {
		return false
	}
	server, err := netip.ParseAddrPort(address)
	if err != nil || server.Port() == 0 || !slices.Contains(*skipped, server.Addr().Unmap()) {
		return false
	}
	dialerCounters.dnsSkipHits.Add(1)
	return true
}
