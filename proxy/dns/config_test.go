package dns

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
	"google.golang.org/protobuf/proto"
)

func TestConfigDiagnostics(t *testing.T) {
	require.NoError(t, new(Config).Validate())
	require.NoError(t, (&Config{RewriteServer: &net.Endpoint{Port: 53}}).Validate())
	c := &Config{
		UserLevel:     3,
		RewriteServer: &net.Endpoint{Network: net.Network_UDP, Address: net.NewIPOrDomain(net.DomainAddress("private.example"))},
		Rule:          []*DNSRuleConfig{{Action: RuleAction_Return, QType: []int32{0, 65535}, RCode: 65535}},
	}
	before := proto.Clone(c)
	require.NoError(t, c.Validate())
	require.Equal(t, "dns outbound rules=1 level=3 rewrite_network=UDP rewrite_address=true rewrite_port=0", c.DiagnosticSummary())
	require.True(t, proto.Equal(before, c))
}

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
			require.Error(t, test.c.Validate())
			require.NotEmpty(t, test.c.DiagnosticSummary())
		})
	}
}
