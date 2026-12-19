package dns

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/dns/localdns"
	"github.com/xtls/xray-core/features/policy"
)

func TestInvalidConfig(t *testing.T) {
	for _, test := range []struct {
		name string
		c    *Config
	}{
		{"nil", nil},
		{"network", &Config{RewriteServer: &net.Endpoint{Network: net.Network(99)}}},
		{"port", &Config{RewriteServer: &net.Endpoint{Port: 65536}}},
		{"address", &Config{RewriteServer: &net.Endpoint{Address: &net.IPOrDomain{}}}},
		{"nil rule", &Config{Rule: []*DNSRuleConfig{nil}}},
		{"action", &Config{Rule: []*DNSRuleConfig{{Action: RuleAction(4)}}}},
		{"rcode", &Config{Rule: []*DNSRuleConfig{{RCode: 65536}}}},
		{"negative type", &Config{Rule: []*DNSRuleConfig{{QType: []int32{-1}}}}},
		{"large type", &Config{Rule: []*DNSRuleConfig{{QType: []int32{65536}}}}},
		{"empty domain", &Config{Rule: []*DNSRuleConfig{{Domain: []*geodata.DomainRule{{}}}}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Error(t, new(Handler).Init(test.c, localdns.New(), policy.DefaultManager{}))
		})
	}
}
