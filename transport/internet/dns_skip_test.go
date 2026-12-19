package internet_test

import (
	"net/netip"
	"testing"

	"github.com/xtls/xray-core/transport/internet"
)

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
