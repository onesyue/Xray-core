package internet_test

import (
	"net/netip"
	"sync"
	"testing"

	"github.com/xtls/xray-core/transport/internet"
)

func TestDNSSkipConcurrentSnapshots(t *testing.T) {
	t.Cleanup(func() { internet.SkipDNSServers(nil) })
	servers := []netip.Addr{netip.MustParseAddr("192.0.2.53"), netip.MustParseAddr("2001:db8::53")}
	internet.SkipDNSServers(servers)
	before := internet.GetDialerStats().DNSSkipHits
	const rounds = 64
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		<-start
		for range rounds {
			servers[0], servers[1] = servers[1], servers[0]
			internet.SkipDNSServers(servers)
		}
	})
	for _, address := range []string{"192.0.2.53:53", "[2001:db8::53]:53"} {
		wg.Go(func() {
			<-start
			for range rounds {
				if !internet.IsSkippedDNSServer(address) {
					t.Errorf("并发更新时丢失了地址 %s", address)
					return
				}
			}
		})
	}
	close(start)
	wg.Wait()
	internet.SkipDNSServers([]netip.Addr{})
	if internet.IsSkippedDNSServer("192.0.2.53:53") {
		t.Error("空列表未清除旧地址")
	}
	if got := internet.GetDialerStats().DNSSkipHits - before; got != 2*rounds {
		t.Errorf("并发命中次数为 %d，预期 %d", got, 2*rounds)
	}
}

func TestSkipDNSServers(t *testing.T) {
	wantStats := internet.GetDialerStats()
	internet.SkipDNSServers([]netip.Addr{netip.MustParseAddr("::ffff:203.0.113.53"), netip.MustParseAddr("2001:db8::53")})
	t.Cleanup(func() { internet.SkipDNSServers(nil) })
	for address, want := range map[string]bool{
		"203.0.113.53:53":   true,
		"[2001:db8::53]:53": true,
		"198.51.100.53:53":  false,
		"localhost:53":      false,
	} {
		if got := internet.IsSkippedDNSServer(address); got != want {
			t.Errorf("跳过判断为 %v，预期 %v", got, want)
		}
		if want {
			wantStats.DNSSkipHits++
		}
	}
	internet.SkipDNSServers(nil)
	if internet.IsSkippedDNSServer("203.0.113.53:53") {
		t.Error("still skipped after SkipDNSServers(nil)")
	}
	if got := internet.GetDialerStats(); got != wantStats {
		t.Errorf("跳过命中次数为 %d，预期 %d", got.DNSSkipHits, wantStats.DNSSkipHits)
	}
}

func TestSkipDNSServerBoundaries(t *testing.T) {
	t.Cleanup(func() { internet.SkipDNSServers(nil) })
	servers := []netip.Addr{{}, netip.MustParseAddr("192.0.2.53"), netip.MustParseAddr("fe80::1%en0")}
	internet.SkipDNSServers(servers)
	servers[1] = netip.MustParseAddr("192.0.2.54")

	for _, tc := range []struct {
		name, address string
		want          bool
	}{
		{"minimum port", "192.0.2.53:1", true},
		{"maximum port and mapped IPv4", "[::ffff:192.0.2.53]:65535", true},
		{"zero port", "192.0.2.53:0", false},
		{"overflow port", "192.0.2.53:65536", false},
		{"missing port", "192.0.2.53", false},
		{"malformed IPv6", "fe80::1%en0:53", false},
		{"matching zone", "[fe80::1%en0]:53", true},
		{"different zone", "[fe80::1%en1]:53", false},
		{"mutated input", "192.0.2.54:53", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantHits := internet.GetDialerStats().DNSSkipHits
			if tc.want {
				wantHits++
			}
			if got := internet.IsSkippedDNSServer(tc.address); got != tc.want {
				t.Errorf("skipped = %v, want %v", got, tc.want)
			}
			if got := internet.GetDialerStats().DNSSkipHits; got != wantHits {
				t.Errorf("hits = %d, want %d", got, wantHits)
			}
		})
	}
	internet.SkipDNSServers(servers)
	if internet.IsSkippedDNSServer("192.0.2.53:53") || !internet.IsSkippedDNSServer("192.0.2.54:53") {
		t.Error("replacement did not take effect")
	}
	internet.SkipDNSServers([]netip.Addr{{}})
	if internet.IsSkippedDNSServer("192.0.2.54:53") {
		t.Error("invalid list did not clear previous entries")
	}
}
