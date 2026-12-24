package conf_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
	. "github.com/xtls/xray-core/infra/conf"
	"github.com/xtls/xray-core/proxy/dns"
)

func TestDNSProxyPortBounds(t *testing.T) {
	for _, tt := range []struct {
		name    string
		input   string
		port    uint32
		invalid bool
	}{
		{"default", `{}`, 0, false},
		{"zero", `{"rewritePort":0}`, 0, false},
		{"maximum", `{"rewritePort":65535}`, 65535, false},
		{"legacy precedence", `{"rewritePort":53,"port":65535}`, 65535, false},
		{"negative", `{"rewritePort":-1}`, 0, true},
		{"overflow", `{"rewritePort":65536}`, 0, true},
		{"legacy overflow", `{"port":65536}`, 0, true},
		{"IPv6", `{"rewriteAddress":"2001:db8::1","rewritePort":53}`, 53, false},
		{"embedded overflow", `{"rewriteAddress":"192.0.2.1:65536"}`, 0, true},
		{"legacy bad port", `{"address":"[2001:db8::1]:bad"}`, 0, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var config DNSOutboundConfig
			err := json.Unmarshal([]byte(tt.input), &config)
			if err != nil {
				if !tt.invalid {
					t.Fatal(err)
				}
				return
			}
			built, err := config.Build()
			if tt.invalid {
				if err == nil || built != nil {
					t.Fatal("应拒绝超出范围的端口")
				}
				return
			}
			if err != nil || built.(*dns.Config).RewriteServer.Port != tt.port {
				t.Fatal("出站端口与预期不符")
			}
		})
	}
}

func TestDnsProxyConfig(t *testing.T) {
	creator := func() Buildable {
		return new(DNSOutboundConfig)
	}

	runMultiTestCase(t, []TestCase{
		{
			Input: `{
				"address": "8.8.8.8",
				"port": 53,
				"network": "tcp"
			}`,
			Parser: loadJSON(creator),
			Output: &dns.Config{
				RewriteServer: &net.Endpoint{
					Network: net.Network_TCP,
					Address: net.NewIPOrDomain(net.IPAddress([]byte{8, 8, 8, 8})),
					Port:    53,
				},
			},
		},
		{
			Input: `{
				"rules": [{
					"action": "direct",
					"qType": "1,3,23-24"
				}, {
					"action": "drop",
					"qType": 28,
					"domain": ["domain:example.com", "full:example.com"]
				}]
			}`,
			Parser: loadJSON(creator),
			Output: &dns.Config{
				RewriteServer: &net.Endpoint{},
				Rule: []*dns.DNSRuleConfig{
					{
						Action: dns.RuleAction_Direct,
						QType:  []int32{1, 3, 23, 24},
					},
					{
						Action: dns.RuleAction_Drop,
						QType:  []int32{28},
						Domain: []*geodata.DomainRule{
							{
								Value: &geodata.DomainRule_Custom{
									Custom: &geodata.Domain{
										Type:  geodata.Domain_Domain,
										Value: "example.com",
									},
								},
							},
							{
								Value: &geodata.DomainRule_Custom{
									Custom: &geodata.Domain{
										Type:  geodata.Domain_Full,
										Value: "example.com",
									},
								},
							},
						},
					},
				},
			},
		},
		{
			Input: `{
				"rules": [{
					"action": "return",
					"rCode": 5,
					"domain": "keyword:example"
				}]
			}`,
			Parser: loadJSON(creator),
			Output: &dns.Config{
				RewriteServer: &net.Endpoint{},
				Rule: []*dns.DNSRuleConfig{
					{
						Action: dns.RuleAction_Return,
						RCode:  5,
						Domain: []*geodata.DomainRule{
							{
								Value: &geodata.DomainRule_Custom{
									Custom: &geodata.Domain{
										Type:  geodata.Domain_Substr,
										Value: "example",
									},
								},
							},
						},
					},
				},
			},
		},
		{
			Input: `{
				"rules": [{
					"action": "drop",
					"qType": 257
				}]
			}`,
			Parser: loadJSON(creator),
			Output: &dns.Config{
				RewriteServer: &net.Endpoint{},
				Rule: []*dns.DNSRuleConfig{
					{
						Action: dns.RuleAction_Drop,
						QType:  []int32{257},
					},
				},
			},
		},
	})
}

// todo: remove legacy
func TestDnsProxyConfigLegacyCompatibility(t *testing.T) {
	creator := func() Buildable {
		return new(DNSOutboundConfig)
	}

	runMultiTestCase(t, []TestCase{
		{
			Input: `{
				"blockTypes": []
			}`,
			Parser: loadJSON(creator),
			Output: &dns.Config{
				RewriteServer: &net.Endpoint{},
				Rule: []*dns.DNSRuleConfig{
					{
						Action: dns.RuleAction_Hijack,
						QType:  []int32{1, 28},
					},
					{
						Action: dns.RuleAction_Return,
						RCode:  5,
					},
				},
			},
		},
		{
			Input: `{
				"blockTypes": [1, 65]
			}`,
			Parser: loadJSON(creator),
			Output: &dns.Config{
				RewriteServer: &net.Endpoint{},
				Rule: []*dns.DNSRuleConfig{
					{
						Action: dns.RuleAction_Return,
						QType:  []int32{1, 65},
						RCode:  5,
					},
					{
						Action: dns.RuleAction_Hijack,
						QType:  []int32{1, 28},
					},
					{
						Action: dns.RuleAction_Return,
						RCode:  5,
					},
				},
			},
		},
		{
			Input: `{
				"nonIPQuery": "drop",
				"blockTypes": [1]
			}`,
			Parser: loadJSON(creator),
			Output: &dns.Config{
				RewriteServer: &net.Endpoint{},
				Rule: []*dns.DNSRuleConfig{
					{
						Action: dns.RuleAction_Drop,
						QType:  []int32{1},
					},
					{
						Action: dns.RuleAction_Hijack,
						QType:  []int32{1, 28},
					},
					{
						Action: dns.RuleAction_Drop,
					},
				},
			},
		},
		{
			Input: `{
				"nonIPQuery": "skip",
				"blockTypes": [65, 28]
			}`,
			Parser: loadJSON(creator),
			Output: &dns.Config{
				RewriteServer: &net.Endpoint{},
				Rule: []*dns.DNSRuleConfig{
					{
						Action: dns.RuleAction_Drop,
						QType:  []int32{65, 28},
					},
					{
						Action: dns.RuleAction_Hijack,
						QType:  []int32{1, 28},
					},
					{
						Action: dns.RuleAction_Direct,
					},
				},
			},
		},
	})
}

// todo: remove legacy
func TestDnsProxyConfigRejectsMixedLegacyAndNewFields(t *testing.T) {
	creator := func() Buildable {
		return new(DNSOutboundConfig)
	}

	_, err := loadJSON(creator)(`{
		"rules": [{
			"action": "direct",
			"qType": 65
		}],
		"blockTypes": [65]
	}`)
	if err == nil || !strings.Contains(err.Error(), `legacy nonIPQuery and blockTypes cannot be mixed with rules`) {
		t.Fatal("expected mixed legacy/new config error, but got ", err)
	}
}
