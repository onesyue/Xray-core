package conf_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
	_ "unsafe"

	"github.com/xtls/xray-core/app/router"
	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	. "github.com/xtls/xray-core/infra/conf"

	"google.golang.org/protobuf/proto"
)

func TestRouterConfig(t *testing.T) {
	createParser := func() func(string) (proto.Message, error) {
		return func(s string) (proto.Message, error) {
			config := new(RouterConfig)
			if err := json.Unmarshal([]byte(s), config); err != nil {
				return nil, err
			}
			return config.Build()
		}
	}

	runMultiTestCase(t, []TestCase{
		{
			Input: `{
				"domainStrategy": "AsIs",
				"rules": [
					{
						"domain": [
							"baidu.com",
							"qq.com"
						],
						"outboundTag": "direct"
					},
					{
						"ip": [
							"10.0.0.0/8",
							"::1/128"
						],
						"outboundTag": "test"
					},{
						"port": "53, 443, 1000-2000",
						"outboundTag": "test"
					},{
						"port": 123,
						"outboundTag": "test"
					}
				],
				"balancers": [
					{
						"tag": "b1",
						"selector": ["test"],
						"fallbackTag": "fall"
					},
					{
						"tag": "b2",
						"selector": ["test"],
						"strategy": {
							"type": "leastload",
							"settings": {
								"healthCheck": {
									"interval": "5m0s",
									"sampling": 2,
									"timeout": "5s",
									"destination": "dest",
									"connectivity": "conn"
								},
								"costs": [
									{
										"regexp": true,
										"match": "\\d+(\\.\\d+)",
										"value": 5
									}
								],
								"baselines": ["400ms", "600ms"],
								"expected": 6,
								"maxRTT": "1000ms",
								"tolerance": 0.5
							}
						},
						"fallbackTag": "fall"
					}
				]
			}`,
			Parser: createParser(),
			Output: &router.Config{
				DomainStrategy: router.Config_AsIs,
				BalancingRule: []*router.BalancingRule{
					{
						Tag:              "b1",
						OutboundSelector: []string{"test"},
						Strategy:         "random",
						FallbackTag:      "fall",
					},
					{
						Tag:              "b2",
						OutboundSelector: []string{"test"},
						Strategy:         "leastload",
						StrategySettings: serial.ToTypedMessage(&router.StrategyLeastLoadConfig{
							Costs: []*router.StrategyWeight{
								{
									Regexp: true,
									Match:  "\\d+(\\.\\d+)",
									Value:  5,
								},
							},
							Baselines: []int64{
								int64(time.Duration(400) * time.Millisecond),
								int64(time.Duration(600) * time.Millisecond),
							},
							Expected:  6,
							MaxRTT:    int64(time.Duration(1000) * time.Millisecond),
							Tolerance: 0.5,
						}),
						FallbackTag: "fall",
					},
				},
				Rule: []*router.RoutingRule{
					{
						Domain: []*geodata.DomainRule{
							{Value: &geodata.DomainRule_Custom{Custom: &geodata.Domain{Type: geodata.Domain_Substr, Value: "baidu.com"}}},
							{Value: &geodata.DomainRule_Custom{Custom: &geodata.Domain{Type: geodata.Domain_Substr, Value: "qq.com"}}},
						},
						TargetTag: &router.RoutingRule_Tag{
							Tag: "direct",
						},
					},
					{
						Ip: []*geodata.IPRule{
							{
								Value: &geodata.IPRule_Custom{
									Custom: &geodata.CIDRRule{
										Cidr: &geodata.CIDR{Ip: []byte{10, 0, 0, 0}, Prefix: 8},
									},
								},
							},
							{
								Value: &geodata.IPRule_Custom{
									Custom: &geodata.CIDRRule{
										Cidr: &geodata.CIDR{Ip: []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}, Prefix: 128},
									},
								},
							},
						},
						TargetTag: &router.RoutingRule_Tag{
							Tag: "test",
						},
					},
					{
						PortList: &net.PortList{
							Range: []*net.PortRange{
								{From: 53, To: 53},
								{From: 443, To: 443},
								{From: 1000, To: 2000},
							},
						},
						TargetTag: &router.RoutingRule_Tag{
							Tag: "test",
						},
					},
					{
						PortList: &net.PortList{
							Range: []*net.PortRange{
								{From: 123, To: 123},
							},
						},
						TargetTag: &router.RoutingRule_Tag{
							Tag: "test",
						},
					},
				},
			},
		},
		{
			Input: `{
				"domainStrategy": "IPIfNonMatch",
				"rules": [
					{
						"domain": [
							"baidu.com",
							"qq.com"
						],
						"outboundTag": "direct"
					},
					{
						"ip": [
							"10.0.0.0/8",
							"::1/128"
						],
						"outboundTag": "test"
					}
				]
			}`,
			Parser: createParser(),
			Output: &router.Config{
				DomainStrategy: router.Config_IpIfNonMatch,
				Rule: []*router.RoutingRule{
					{
						Domain: []*geodata.DomainRule{
							{Value: &geodata.DomainRule_Custom{Custom: &geodata.Domain{Type: geodata.Domain_Substr, Value: "baidu.com"}}},
							{Value: &geodata.DomainRule_Custom{Custom: &geodata.Domain{Type: geodata.Domain_Substr, Value: "qq.com"}}},
						},
						TargetTag: &router.RoutingRule_Tag{
							Tag: "direct",
						},
					},
					{
						Ip: []*geodata.IPRule{
							{
								Value: &geodata.IPRule_Custom{
									Custom: &geodata.CIDRRule{
										Cidr: &geodata.CIDR{Ip: []byte{10, 0, 0, 0}, Prefix: 8},
									},
								},
							},
							{
								Value: &geodata.IPRule_Custom{
									Custom: &geodata.CIDRRule{
										Cidr: &geodata.CIDR{Ip: []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}, Prefix: 128},
									},
								},
							},
						},
						TargetTag: &router.RoutingRule_Tag{
							Tag: "test",
						},
					},
				},
			},
		},
	})
}

func TestRouterInvalidRules(t *testing.T) {
	for _, tc := range []struct{ name, rule string }{
		{"空内容", ""},
		{"空白", " \t"},
		{"空值", "null"},
		{"错误类型", "[]"},
		{"无效语法", `{"port":`},
		{"缺少目标", `{"port":443}`},
		{"空白目标", `{"outboundTag":"  ","port":443}`},
		{"缺少条件", `{"outboundTag":"direct"}`},
		{"空条件", `{"balancerTag":"b","domain":[],"network":[],"port":""}`},
		{"空协议", `{"outboundTag":"direct","protocol":""}`},
		{"未知网络", `{"outboundTag":"direct","network":"invalid"}`},
		{"空入站项", `{"outboundTag":"direct","inboundTag":[null]}`},
		{"端口越界", `{"outboundTag":"direct","network":"tcp","port":65537}`},
		{"源端口倒序", `{"outboundTag":"direct","sourcePort":"90-80"}`},
		{"无效属性正则", `{"outboundTag":"direct","attrs":{"path":"["}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := RouterConfig{RuleList: []json.RawMessage{
				json.RawMessage(`{"outboundTag":"direct","port":80}`),
				json.RawMessage(tc.rule),
			}}
			if got, err := c.Build(); err == nil || got != nil {
				t.Fatal("无效规则应返回错误，不能返回部分配置")
			}
		})
	}
}

func TestRouterRuleAliases(t *testing.T) {
	c := RouterConfig{RuleList: []json.RawMessage{
		json.RawMessage(`{"balancerTag":"b","source":"127.0.0.1"}`),
		json.RawMessage(`{"outboundTag":"direct","domains":"example.com"}`),
		json.RawMessage(`{"outboundTag":"direct","port":65535,"attrs":{"path":"^/"}}`),
	}}
	got, err := c.Build()
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Rule) != 3 || len(got.Rule[0].SourceIp) != 1 || got.Rule[0].GetBalancingTag() != "b" ||
		len(got.Rule[1].Domain) != 1 || got.Rule[2].PortList.Range[0].To != 65535 {
		t.Fatal("规则别名、负载均衡目标或端口上界未正确保留")
	}
}

func TestRouterEmptyConfig(t *testing.T) {
	if got, err := (*RouterConfig)(nil).Build(); err == nil || got != nil {
		t.Fatal("路由配置为空指针时应返回错误")
	}
	got, err := new(RouterConfig).Build()
	if err != nil || !proto.Equal(got, &router.Config{}) {
		t.Fatal("空对象应保留默认路由配置")
	}
}

func TestBalancerInvalidConfig(t *testing.T) {
	for _, tc := range []struct{ name, input string }{
		{"空项", `null`},
		{"空对象", `{}`},
		{"空选择器列表", `{"tag":"b","selector":[]}`},
		{"无效策略", `{"tag":"b","selector":["a"],"strategy":{"type":"other"}}`},
		{"空权重项", `{"tag":"b","selector":["a"],"strategy":{"type":"leastLoad","settings":{"costs":[null]}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var b *BalancingRule
			if err := json.Unmarshal([]byte(tc.input), &b); err != nil {
				t.Fatal(err)
			}
			c := RouterConfig{Balancers: []*BalancingRule{b}}
			if got, err := c.Build(); err == nil || got != nil {
				t.Fatal("无效负载均衡配置应返回错误")
			}
		})
	}
}

func TestBalancerStrategyDefaults(t *testing.T) {
	for _, tc := range []struct{ name, input, want string }{
		{"默认策略", "", "random"},
		{"混合大小写", "RoundRobin", "roundrobin"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := BalancingRule{Tag: "b", Selectors: StringList{""}, Strategy: StrategyConfig{Type: tc.input}}
			got, err := b.Build()
			if err != nil || got.Strategy != tc.want || b.Strategy.Type != tc.input {
				t.Fatal("策略应在构建结果中规范化，原配置应保持不变")
			}
		})
	}
}

func TestRouterScriptConfig(t *testing.T) {
	for _, test := range []struct {
		name      string
		input     string
		wantError bool
	}{
		{name: "script only", input: `{"script":"missing.lua"}`},
		{name: "empty rules", input: `{"script":"missing.lua","rules":[]}`},
		{name: "balancers", input: `{"script":"missing.lua","balancers":[{"tag":"b1","selector":["direct"]}]}`},
		{name: "default domain strategy", input: `{"script":"missing.lua","domainStrategy":"AsIs"}`, wantError: true},
		{name: "IP domain strategy", input: `{"script":"missing.lua","domainStrategy":"IPIfNonMatch"}`, wantError: true},
		{name: "empty domain strategy", input: `{"script":"missing.lua","domainStrategy":""}`, wantError: true},
		{name: "rules", input: `{"script":"missing.lua","rules":[{"outboundTag":"direct","domain":["example.com"]}]}`, wantError: true},
		{name: "empty script", input: `{"script":"","domainStrategy":"IPOnDemand","rules":[{"outboundTag":"direct","domain":["example.com"]}]}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			var config RouterConfig
			if err := json.Unmarshal([]byte(test.input), &config); err != nil {
				t.Fatal(err)
			}
			built, err := config.Build()
			if test.wantError {
				if built != nil || err == nil || !strings.Contains(err.Error(), "routing script cannot be used with domainStrategy or rules") {
					t.Fatalf("Build() = %v, %v; want nil config and script conflict error", built, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if built.Script != config.Script || len(built.Rule) != len(config.RuleList) || len(built.BalancingRule) != len(config.Balancers) {
				t.Fatalf("Build() did not preserve script, rules or balancers: %v", built)
			}
		})
	}
}
