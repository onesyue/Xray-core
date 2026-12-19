package internet

import (
	"net/netip"
	"slices"
	"strconv"
	"strings"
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
	return err == nil && slices.Contains(*skipped, server.Addr().Unmap())
}

// DNSSkipDiagnostic separates the active IP list from a proposed rule list.
type DNSSkipDiagnostic struct {
	ValidTarget  bool
	Skipped      bool // Current IsSkippedDNSServer decision.
	MatchedRule  int  // First matching proposed rule, zero-based, or -1.
	InvalidRules int
}

// DiagnoseDNSSkip checks a host:port without resolving it or installing rules.
// Proposed rules are literal IPs, CIDRs or ASCII hostnames. A hostname matches
// itself and its subdomains, ignoring case and a single trailing root dot.
func DiagnoseDNSSkip(address string, rules []string) DNSSkipDiagnostic {
	result := DNSSkipDiagnostic{MatchedRule: -1}
	var ip netip.Addr
	var domain string
	if server, err := netip.ParseAddrPort(address); err == nil {
		ip = server.Addr().Unmap()
		result.Skipped = IsSkippedDNSServer(address)
	} else if host, port, ok := strings.Cut(address, ":"); ok {
		if _, err := strconv.ParseUint(port, 10, 16); err == nil {
			domain = dnsSkipDomain(host)
		}
	}
	result.ValidTarget = ip.IsValid() || domain != ""
	for i, rule := range rules {
		matched, valid := matchDNSSkipRule(rule, ip, domain)
		if !valid {
			result.InvalidRules++
		} else if matched && result.MatchedRule == -1 {
			result.MatchedRule = i
		}
	}
	return result
}

func matchDNSSkipRule(rule string, ip netip.Addr, domain string) (matched, valid bool) {
	if strings.Contains(rule, "/") {
		prefix, err := netip.ParsePrefix(rule)
		if err != nil {
			return false, false
		}
		if prefix.Addr().Is4In6() && prefix.Bits() >= 96 {
			prefix = netip.PrefixFrom(prefix.Addr().Unmap(), prefix.Bits()-96)
		}
		return prefix.Contains(ip), true
	}
	if addr, err := netip.ParseAddr(rule); err == nil {
		return addr.Unmap() == ip, true
	}
	name := dnsSkipDomain(rule)
	if name == "" {
		return false, false
	}
	return domain == name || strings.HasSuffix(domain, "."+name), true
}

func dnsSkipDomain(name string) string {
	name = strings.TrimSuffix(name, ".")
	if len(name) == 0 || len(name) > 253 {
		return ""
	}
	var hasLetter bool
	for label := range strings.SplitSeq(name, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return ""
		}
		hasLetter = false
		for _, c := range label {
			switch {
			case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z':
				hasLetter = true
			case '0' <= c && c <= '9', c == '-':
			default:
				return ""
			}
		}
	}
	// A malformed IPv4 literal must not become a domain suffix.
	if !hasLetter {
		return ""
	}
	return strings.ToLower(name)
}
