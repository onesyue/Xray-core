package dns_test

import (
	"testing"

	"github.com/xtls/xray-core/features/dns"
)

func TestSummarizeIPOption(t *testing.T) {
	for _, tc := range []struct {
		name string
		v4   bool
		v6   bool
	}{
		{"none", false, false},
		{"ipv4", true, false},
		{"ipv6", false, true},
		{"dual-stack", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			for _, fake := range []bool{false, true} {
				option := dns.IPOption{IPv4Enable: tc.v4, IPv6Enable: tc.v6, FakeEnable: fake}
				want := dns.IPOptionSummary{Families: tc.name, FakeEnabled: fake}
				if got := dns.SummarizeIPOption(option); got != want {
					t.Errorf("SummarizeIPOption(%+v) = %+v, want %+v", option, got, want)
				}
			}
		})
	}
}
