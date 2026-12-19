package conf_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/xtls/xray-core/app/dns"
	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
	. "github.com/xtls/xray-core/infra/conf"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
)

func TestDNSConfigParsing(t *testing.T) {
	parserCreator := func() func(string) (proto.Message, error) {
		return func(s string) (proto.Message, error) {
			config := new(DNSConfig)
			if err := json.Unmarshal([]byte(s), config); err != nil {
				return nil, err
			}
			return config.Build()
		}
	}
	expectedServeStale := true
	expectedServeExpiredTTL := uint32(172800)
	testCases := []TestCase{
		{
			Input: `{
				"servers": [{
					"address": "8.8.8.8",
					"port": 5353,
					"skipFallback": true,
					"domains": ["domain:example.com"],
					"serveStale": true,
					"serveExpiredTTL": 172800
				}],
				"hosts": {
					"domain:example.com": "google.com",
					"example.com": "127.0.0.1",
					"keyword:google": ["8.8.8.8", "8.8.4.4"],
					"regexp:.*\\.com": "8.8.4.4",
					"www.example.org": ["127.0.0.1", "127.0.0.2"]
				},
				"clientIp": "10.0.0.1",
				"queryStrategy": "UseIPv4",
				"disableCache": true,
				"serveStale": false,
				"serveExpiredTTL": 86400,
				"disableFallback": true
			}`,
			Parser: parserCreator(),
			Output: &dns.Config{
				NameServer: []*dns.NameServer{
					{
						Address: &net.Endpoint{
							Address: &net.IPOrDomain{
								Address: &net.IPOrDomain_Ip{
									Ip: []byte{8, 8, 8, 8},
								},
							},
							Network: net.Network_UDP,
							Port:    5353,
						},
						SkipFallback: true,
						Domain: []*geodata.DomainRule{
							{
								Value: &geodata.DomainRule_Custom{Custom: &geodata.Domain{Type: geodata.Domain_Domain, Value: "example.com"}},
							},
						},
						ServeStale:      &expectedServeStale,
						ServeExpiredTTL: &expectedServeExpiredTTL,
						PolicyID:        1, // Servers with certain identical fields share this ID, incrementing starting from 1. See: Build PolicyID
					},
				},
				StaticHosts: []*dns.Config_HostMapping{
					{
						Domain:        &geodata.DomainRule{Value: &geodata.DomainRule_Custom{Custom: &geodata.Domain{Type: geodata.Domain_Domain, Value: "example.com"}}},
						ProxiedDomain: "google.com",
					},
					{
						Domain: &geodata.DomainRule{Value: &geodata.DomainRule_Custom{Custom: &geodata.Domain{Type: geodata.Domain_Full, Value: "example.com"}}},
						Ip:     [][]byte{{127, 0, 0, 1}},
					},
					{
						Domain: &geodata.DomainRule{Value: &geodata.DomainRule_Custom{Custom: &geodata.Domain{Type: geodata.Domain_Substr, Value: "google"}}},
						Ip:     [][]byte{{8, 8, 8, 8}, {8, 8, 4, 4}},
					},
					{
						Domain: &geodata.DomainRule{Value: &geodata.DomainRule_Custom{Custom: &geodata.Domain{Type: geodata.Domain_Regex, Value: ".*\\.com"}}},
						Ip:     [][]byte{{8, 8, 4, 4}},
					},
					{
						Domain: &geodata.DomainRule{Value: &geodata.DomainRule_Custom{Custom: &geodata.Domain{Type: geodata.Domain_Full, Value: "www.example.org"}}},
						Ip:     [][]byte{{127, 0, 0, 1}, {127, 0, 0, 2}},
					},
				},
				ClientIp:        []byte{10, 0, 0, 1},
				QueryStrategy:   dns.QueryStrategy_USE_IP4,
				DisableCache:    true,
				ServeStale:      false,
				ServeExpiredTTL: 86400,
				DisableFallback: true,
			},
		},
	}

	for _, testCase := range testCases {
		actual, err := testCase.Parser(testCase.Input)
		if err != nil {
			t.Fatal(err)
		}

		if diff := cmp.Diff(
			testCase.Output,
			actual,
			protocmp.Transform(),
			protocmp.SortRepeatedFields(&dns.Config{}, "static_hosts"),
		); diff != "" {
			t.Fatalf("Failed in test case:\n%s\nDiff (-want +got):\n%s", testCase.Input, diff)
		}
	}
}

func TestDNSNameServerID(t *testing.T) {
	var parsed DNSConfig
	if err := json.Unmarshal([]byte(`{"servers":[{"id":"primary","address":"1.1.1.1"}]}`), &parsed); err != nil {
		t.Fatal(err)
	}
	built, err := parsed.Build()
	if err != nil {
		t.Fatal(err)
	}
	if len(built.NameServer) != 1 || built.NameServer[0].Id != "primary" {
		t.Fatalf("nameserver IDs = %v, want primary", built.NameServer)
	}
}

func TestDNSScriptConfig(t *testing.T) {
	for _, test := range []struct {
		name      string
		input     string
		wantError string
	}{
		{name: "script only", input: `{"script":"script.lua"}`},
		{name: "compatible fields", input: `{"script":"script.lua","servers":["1.1.1.1",{"id":"primary","address":"8.8.8.8","expectedIPs":["8.8.8.8"],"queryStrategy":"UseIPv4","disableCache":true}],"hosts":{"example.com":"127.0.0.1"},"disableCache":true}`},
		{name: "disabled options", input: `{"script":"script.lua","disableFallback":false,"disableFallbackIfMatch":false,"enableParallelQuery":false,"servers":[{"address":"1.1.1.1","domains":[],"skipFallback":false,"finalQuery":false}]}`},
		{name: "domains", input: `{"script":"script.lua","servers":[{"address":"1.1.1.1","domains":["domain:example.com"]}]}`, wantError: "domains"},
		{name: "skip fallback", input: `{"script":"script.lua","servers":[{"address":"1.1.1.1","skipFallback":true}]}`, wantError: "skipFallback"},
		{name: "final query", input: `{"script":"script.lua","servers":[{"address":"1.1.1.1","finalQuery":true}]}`, wantError: "finalQuery"},
		{name: "later server", input: `{"script":"script.lua","servers":["1.1.1.1",{"address":"8.8.8.8","finalQuery":true}]}`, wantError: "server 1"},
		{name: "disable fallback", input: `{"script":"script.lua","disableFallback":true}`, wantError: "disableFallback"},
		{name: "disable fallback if match", input: `{"script":"script.lua","disableFallbackIfMatch":true}`, wantError: "disableFallbackIfMatch"},
		{name: "parallel query", input: `{"script":"script.lua","enableParallelQuery":true}`, wantError: "enableParallelQuery"},
		{name: "empty script", input: `{"script":"","disableFallback":true,"disableFallbackIfMatch":true,"enableParallelQuery":true,"servers":[{"address":"1.1.1.1","domains":["example.com"],"skipFallback":true,"finalQuery":true}]}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			var config DNSConfig
			if err := json.Unmarshal([]byte(test.input), &config); err != nil {
				t.Fatal(err)
			}
			built, err := config.Build()
			if test.wantError != "" {
				if built != nil || err == nil || !strings.Contains(err.Error(), "DNS script cannot be used with ") || !strings.Contains(err.Error(), test.wantError) {
					t.Fatalf("Build() = %v, %v; want nil config and script conflict error mentioning %s", built, err, test.wantError)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if built.Script != config.Script || len(built.NameServer) != len(config.Servers) {
				t.Fatalf("Build() did not preserve script or servers: %v", built)
			}
		})
	}
}

func checkDiagnosticSummary[T comparable](t *testing.T, config any, summarize func() T, want T) {
	t.Helper()
	before, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	got := summarize()
	if got != want || summarize() != got {
		t.Fatal("诊断摘要不符合预期或重复读取结果不同")
	}
	encoded, err := json.Marshal(got)
	if err != nil || strings.Contains(string(encoded), "sensitive") || strings.Contains(string(encoded), "192.0.2.") {
		t.Fatal("摘要无法序列化或含有敏感配置")
	}
	after, err := json.Marshal(config)
	if err != nil || string(after) != string(before) {
		t.Fatal("诊断改变了原配置")
	}
}

func TestDNSDiagnosticSummary(t *testing.T) {
	var config DNSConfig
	if err := json.Unmarshal([]byte(`{
		"servers":["https://user:sensitive@dns.invalid/query?token=sensitive",
			"https://user:sensitive@dns.invalid/query?token=sensitive",
			{"address":"192.0.2.1","id":"sensitive","domains":["sensitive.invalid"],"expectIPs":["192.0.2.2"]},
			null,{"address":"tcp://sensitive.invalid:65536"}],
		"script":"sensitive","hosts":{"sensitive.invalid":"192.0.2.3"},"useSystemHosts":true
	}`), &config); err != nil {
		t.Fatal(err)
	}
	checkDiagnosticSummary(t, &config, config.DiagnosticSummary, DNSDiagnosticSummary{
		ServerCount: 5, DuplicateServerCount: 1, InvalidAddressCount: 2, DomainRuleCount: 1, HostCount: 1, HasScript: true,
	})
	if (*DNSConfig)(nil).DiagnosticSummary() != (DNSDiagnosticSummary{}) {
		t.Fatal("缺省配置应返回空摘要")
	}
}

func TestDNSInvalidServer(t *testing.T) {
	for _, tt := range []struct{ name, server string }{
		{"null", `null`},
		{"missing", `{}`},
		{"empty", `"  "`},
		{"negative port", `{"address":"sensitive","port":-1}`},
		{"overflow port", `{"address":"sensitive","port":65536}`},
		{"bare IPv4 port", `"192.0.2.1:65536"`},
		{"bare IPv6 port", `"[2001:db8::1]:bad"`},
		{"empty URL port", `"tcp://sensitive.invalid:"`},
		{"zero URL port", `"tcp://sensitive.invalid:0"`},
		{"overflow URL port", `"https://user:sensitive@dns.invalid:65536/query"`},
		{"bad URL port", `"https://user:sensitive@dns.invalid:bad/query"`},
		{"no prefix", `{"address":"localhost","expectedIPs":["192.0.2.1/"]}`},
		{"bad legacy prefix", `{"address":"localhost","expectIPs":["192.0.2.1/33"]}`},
		{"bad reverse prefix", `{"address":"localhost","unexpectedIPs":["!2001:db8::/"]}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var config Config
			err := json.Unmarshal([]byte(`{"dns":{"servers":[`+tt.server+`]}}`), &config)
			if err == nil {
				if err := (FakeDNSPostProcessingStage{}).Process(&config); err != nil {
					t.Fatal(err)
				}
				if built, buildErr := config.DNSConfig.Build(); built != nil {
					t.Fatal("无效服务器生成了配置")
				} else {
					err = buildErr
				}
			}
			if err == nil || strings.Contains(err.Error(), "sensitive") || strings.Contains(err.Error(), "192.0.2.") {
				t.Fatal("应返回不含原始配置的错误")
			}
		})
	}
}

func TestDNSDuplicateServers(t *testing.T) {
	var config DNSConfig
	if err := json.Unmarshal([]byte(`{"servers":[
		"192.0.2.1",{"address":"192.0.2.1","port":65535},{"address":"192.0.2.1","port":0},
		{"address":"192.0.2.1","id":"second"},{"address":"192.0.2.1","disableCache":false},
		{"address":"192.0.2.1","expectIPs":["*","192.0.2.0/24","!2001:db8::/32"]},
		"tcp://[2001:db8::1]:65535", "2001:db8::1"
	]}`), &config); err != nil {
		t.Fatal(err)
	}
	built, err := config.Build()
	if err != nil {
		t.Fatal(err)
	}
	ns := built.NameServer
	if len(ns) != 7 || ns[0].Address.Port != 0 || ns[1].Address.Port != 65535 || ns[2].Id != "second" ||
		ns[3].DisableCache == nil || !ns[4].ActPrior || len(ns[4].ExpectedIp) != 2 ||
		ns[0].PolicyID != ns[1].PolicyID || ns[0].PolicyID == ns[4].PolicyID {
		t.Fatal("重复项处理改变了服务器顺序、端口或策略")
	}
	if len(config.Servers) != 8 || config.Servers[5].ExpectedIPs != nil {
		t.Fatal("构建过程中改变了原配置")
	}
	config.Script = "script.lua"
	scripted, err := config.Build()
	if err != nil || len(scripted.NameServer) != 8 || !proto.Equal(scripted.NameServer[0], scripted.NameServer[2]) {
		t.Fatal("脚本模式必须保留重复服务器的索引")
	}
}
