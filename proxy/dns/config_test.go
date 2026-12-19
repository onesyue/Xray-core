package dns

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/dns/localdns"
	"github.com/xtls/xray-core/features/policy"
	"google.golang.org/protobuf/proto"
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

func TestDiagnosticSummary(t *testing.T) {
	require.Equal(t, "dns outbound config=nil", (*Config)(nil).DiagnosticSummary())
	require.Equal(t, "dns handler=nil", (*Handler)(nil).DiagnosticSummary())
	require.Equal(t, "dns outbound rules=0 level=0 rewrite_network=Unknown rewrite_address=false rewrite_port=0", new(Config).DiagnosticSummary())

	c := &Config{
		UserLevel: 1,
		RewriteServer: &net.Endpoint{
			Network: net.Network_UDP, Address: net.NewIPOrDomain(net.DomainAddress("private.example")), Port: 53,
		},
		Rule: []*DNSRuleConfig{{Action: RuleAction_Return, QType: []int32{1}}},
	}
	before := proto.Clone(c)
	require.Equal(t, "dns outbound rules=1 level=1 rewrite_network=UDP rewrite_address=true rewrite_port=53", c.DiagnosticSummary())
	require.True(t, proto.Equal(before, c))

	h := new(Handler)
	require.NoError(t, h.Init(c, localdns.New(), policy.DefaultManager{}))
	c.Rule, c.RewriteServer = nil, nil
	require.Equal(t, "dns handler rules=1 rewrite_network=UDP rewrite_address=true rewrite_port=53 idle=10m0s own_link_verifier=false", h.DiagnosticSummary())
	require.Equal(t, "private.example", h.rewriteServer.Address.Domain())
}
