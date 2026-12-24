package conf_test

import (
	"bytes"
	"encoding/json"
	"reflect"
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

func TestRouterDiagnostics(t *testing.T) {
	for _, c := range []*Config{nil, {}, {RouterConfig: &RouterConfig{}, Policy: &PolicyConfig{}}} {
		if !reflect.DeepEqual(c.RoutingDiagnostics(), RoutingDiagnostics{}) {
			t.Fatal("空配置应返回空摘要")
		}
	}
	var c Config
	if err := json.Unmarshal([]byte(`{
		"routing": {
			"rules": [{"domain":["ext:missing.dat:example"],"balancerTag":"a"}],
			"balancers": [{"tag":"a","selector":["node"],"strategy":{"type":"RoundRobin"}}]
		},
		"policy": {"levels":{"0":{},"7":{"connIdle":0}},"system":{}},
		"observatory": {"subjectSelector":["node"]},
		"burstObservatory": {"subjectSelector":["a","b"],"pingConfig":{}}
	}`), &c); err != nil {
		t.Fatal(err)
	}
	want := RoutingDiagnostics{
		RuleCount: 1, BalancerCount: 1, PolicyLevelCount: 2, HasSystemPolicy: true,
		ObservatoryCount: 2, ObservatorySelectorCount: 3,
	}
	before, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("并发读取", func(t *testing.T) {
		for range 8 {
			t.Run("只读摘要", func(t *testing.T) {
				t.Parallel()
				if !reflect.DeepEqual(c.RoutingDiagnostics(), want) {
					t.Error("计数错误或有效配置产生了告警")
				}
			})
		}
	})
	after, err := json.Marshal(c)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("诊断改写了输入配置")
	}
}

func TestRouterDiagnosticsWarnings(t *testing.T) {
	var c Config
	if err := json.Unmarshal([]byte(`{
		"routing": {
			"script":"SENSITIVE-script",
			"balancers":[null,{"tag":"b","selector":["SENSITIVE-selector"]},
				{"tag":"b","selector":["a"]},
				{"tag":"c","selector":["a"],"strategy":{"type":"SENSITIVE-strategy"}}],
			"rules":[null,{"outboundTag":"d","domain":{"token":"SENSITIVE-invalid"}},
				{"ruleTag":"SENSITIVE-rule","port":80,"balancerTag":"SENSITIVE-missing"},
				{"ruleTag":"SENSITIVE-rule","user":["SENSITIVE-user"],"balancerTag":"b","outboundTag":"SENSITIVE-out",
				 "webhook":{"url":"https://example.org/SENSITIVE-path","headers":{"Authorization":"Bearer SENSITIVE-token"}}}]
		},
		"policy":{"levels":{"0":null,"2":{},"5":null}},
		"observatory":{"probeURL":"https://example.org/?key=SENSITIVE-probe","probeInterval":"-1s"},
		"burstObservatory":{"pingConfig":{"destination":"SENSITIVE-dest","timeout":"-1ns","interval":"-1s"}}
	}`), &c); err != nil {
		t.Fatal(err)
	}
	got := c.RoutingDiagnostics()
	if got.RuleCount != 4 || got.BalancerCount != 4 || got.PolicyLevelCount != 3 || got.ObservatoryCount != 2 {
		t.Fatal("计数应包含所有声明的条目")
	}
	data, err := json.Marshal(got)
	if err != nil || bytes.Contains(data, []byte("SENSITIVE")) {
		t.Fatal("诊断摘要序列化失败或包含配置原文")
	}
	paths := []string{
		"routing.script", "routing.balancers[0]", "routing.balancers[2].tag", "routing.balancers[3]",
		"routing.rules[0]", "routing.rules[1]", "routing.rules[2].balancerTag",
		"routing.rules[3].ruleTag", "routing.rules[3].balancerTag", "policy.levels",
		"observatory.probeInterval", "burstObservatory.pingConfig.timeout", "burstObservatory.pingConfig.interval",
	}
	if len(got.Warnings) != len(paths) {
		t.Fatalf("期望 %d 条告警，实际 %d 条", len(paths), len(got.Warnings))
	}
	for i, path := range paths {
		if got.Warnings[i].Path != path || got.Warnings[i].Message == "" {
			t.Errorf("第 %d 条告警路径或提示有误", i+1)
		}
	}
	got.Warnings[0].Message = ""
	if c.RoutingDiagnostics().Warnings[0].Message == "" {
		t.Fatal("不同调用不应共享告警内容")
	}
	c = Config{BurstObservatory: &BurstObservatoryConfig{}}
	if d := c.RoutingDiagnostics(); len(d.Warnings) != 1 || d.Warnings[0].Path != "burstObservatory.pingConfig" {
		t.Fatal("缺少探测配置时应给出对应告警")
	}
}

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
		{"域名为 null", `{"outboundTag":"direct","domain":null,"port":443}`},
		{"别名为 null", `{"outboundTag":"direct","domains":null,"network":"tcp"}`},
		{"混合未知网络", `{"outboundTag":"direct","domain":"ok.test","network":"tcp,invalid"}`},
		{"空别名覆盖", `{"outboundTag":"direct","domain":["full:ok.test"],"domains":[],"port":443}`},
		{"别名覆盖无效规则", `{"outboundTag":"direct","domain":"regexp:[","domains":"ok.test"}`},
		{"空域名项", `{"outboundTag":"direct","domains":["ok.test",null]}`},
		{"空白域名项", `{"outboundTag":"direct","domain":["  "],"network":"tcp"}`},
		{"尾随逗号", `{"outboundTag":"direct","domain":"ok.test,"}`},
		{"空关键词", `{"outboundTag":"direct","domain":"keyword:"}`},
		{"空后缀", `{"outboundTag":"direct","domains":"domain: "}`},
		{"空完整域名", `{"outboundTag":"direct","domain":"full:"}`},
		{"空正则", `{"outboundTag":"direct","domain":"regexp:"}`},
		{"无效域名正则", `{"outboundTag":"direct","domain":"regexp:["}`},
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
		json.RawMessage(`{"outboundTag":"direct","domain":"old.test","domains":"example.com"}`),
		json.RawMessage(`{"outboundTag":"direct","port":65535,"attrs":{"path":"^/"}}`),
	}}
	got, err := c.Build()
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Rule) != 3 || len(got.Rule[0].SourceIp) != 1 || got.Rule[0].GetBalancingTag() != "b" ||
		len(got.Rule[1].Domain) != 1 || got.Rule[1].Domain[0].GetCustom().GetValue() != "example.com" ||
		got.Rule[2].PortList.Range[0].To != 65535 {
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
