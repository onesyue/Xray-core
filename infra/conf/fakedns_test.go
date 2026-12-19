package conf_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/xtls/xray-core/features/dns"
	. "github.com/xtls/xray-core/infra/conf"
)

func TestFakeDNSDiagnosticSummary(t *testing.T) {
	var config FakeDNSConfig
	if err := json.Unmarshal([]byte(`[
		{"ipPool":"192.0.2.1/24","poolSize":255},
		{"ipPool":"2001:db8::/64","poolSize":65535},
		{"ipPool":"sensitive","poolSize":1},null
	]`), &config); err != nil {
		t.Fatal(err)
	}
	checkDiagnosticSummary(t, &config, config.DiagnosticSummary, FakeDNSDiagnosticSummary{
		PoolCount: 4, IPv4PoolCount: 1, IPv6PoolCount: 1, InvalidPoolCount: 2,
	})
	if (*FakeDNSConfig)(nil).DiagnosticSummary() != (FakeDNSDiagnosticSummary{}) {
		t.Fatal("缺省配置应返回空摘要")
	}
}

func TestFakeDNSInvalidPools(t *testing.T) {
	for _, tt := range []struct{ name, input string }{
		{"null", `null`},
		{"empty object", `{}`},
		{"empty array", `[]`},
		{"null element", `[{"ipPool":"192.0.2.0/24","poolSize":1},null]`},
		{"blank pool", `{"ipPool":" ","poolSize":1}`},
		{"missing prefix", `{"ipPool":"192.0.2.1","poolSize":1}`},
		{"invalid IPv4", `{"ipPool":"192.0.2.0/33","poolSize":1}`},
		{"invalid IPv6", `{"ipPool":"2001:db8::/129","poolSize":1}`},
		{"zero", `{"ipPool":"192.0.2.0/24","poolSize":0}`},
		{"negative", `{"ipPool":"192.0.2.0/24","poolSize":-1}`},
		{"full", `{"ipPool":"192.0.2.0/24","poolSize":256}`},
		{"too large", `{"ipPool":"2001:db8::/127","poolSize":3}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var config FakeDNSConfig
			if err := json.Unmarshal([]byte(tt.input), &config); err != nil {
				t.Fatal(err)
			}
			built, err := config.Build()
			if built != nil || err == nil || strings.Contains(err.Error(), "192.0.2.") || strings.Contains(err.Error(), "2001:db8") {
				t.Fatal("无效地址池应返回不含网段的错误，且不生成部分配置")
			}
		})
	}
}

func TestFakeDNSPoolForms(t *testing.T) {
	var config FakeDNSConfig
	const v4 = `{"ipPool":"192.0.2.1/24","poolSize":255}`
	const v6 = `{"ipPool":"2001:db8::/64","poolSize":65535}`
	for _, input := range []string{v4, "[" + v4 + "," + v6 + "]", v6} {
		if err := json.Unmarshal([]byte(input), &config); err != nil {
			t.Fatal(err)
		}
		built, err := config.Build()
		if err != nil {
			t.Fatal(err)
		}
		roundTrip, err := json.Marshal(&config)
		if err != nil || string(roundTrip) != input {
			t.Fatal("重复解析后未保留当前地址池格式")
		}
		if input != v6 && (built.Pools[0].IpPool != "192.0.2.1/24" || built.Pools[0].LruSize != 255) {
			t.Fatal("单池配置改变了主机位或容量")
		}
		if input != v4 && built.Pools[len(built.Pools)-1].IpPool != "2001:db8::/64" {
			t.Fatal("IPv6 地址池丢失")
		}
	}
}

func TestFakeDNSDefaultPools(t *testing.T) {
	var config Config
	if err := json.Unmarshal([]byte(`{"dns":{"servers":["fakedns"]},
		"inbounds":[{"sniffing":{"enabled":true,"destOverride":["fakedns"]}}]}`), &config); err != nil {
		t.Fatal(err)
	}
	if err := (FakeDNSPostProcessingStage{}).Process(&config); err != nil {
		t.Fatal(err)
	}
	built, err := config.FakeDNS.Build()
	if err != nil || len(built.Pools) != 2 || built.Pools[0].IpPool != dns.FakeIPv4Pool ||
		built.Pools[1].IpPool != dns.FakeIPv6Pool || built.Pools[0].LruSize != 32768 || built.Pools[1].LruSize != 32768 {
		t.Fatal("双栈默认地址池或容量发生变化")
	}
}
