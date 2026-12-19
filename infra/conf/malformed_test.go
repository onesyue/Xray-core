package conf_test

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/xtls/xray-core/infra/conf"
)

func TestConfigBuildPartial(t *testing.T) {
	for _, tc := range []struct {
		name    string
		input   string
		wantErr bool
	}{
		{"empty", `{}`, false},
		{"removed reverse", `{"reverse":{}}`, true},
		{"empty lists", `{"routing":{"balancers":[]},"dns":{"servers":[],"hosts":{}},"geodata":{"assets":[]}}`, false},
		{"missing server", `{"dns":{"servers":[null]}}`, true},
		{"missing address", `{"dns":{"servers":[{}]}}`, true},
		{"missing host", `{"dns":{"hosts":{"sample":null}}}`, true},
		{"missing host element", `{"dns":{"hosts":{"sample":[null]}}}`, true},
		{"missing pool", `{"fakeDns":[null]}`, true},
		{"missing balancer", `{"routing":{"balancers":[null]}}`, true},
		{"missing asset", `{"geodata":{"assets":[null]}}`, true},
		{"missing socket option", `{"outbounds":[{"protocol":"direct","streamSettings":{"sockopt":{"customSockopt":[null]}}}]}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cfg conf.Config
			if err := json.Unmarshal([]byte(tc.input), &cfg); err != nil {
				t.Fatal("unexpected decode failure")
			}
			if _, err := cfg.Build(); (err != nil) != tc.wantErr {
				t.Fatal("unexpected build result")
			}
		})
	}
}

func TestDNSBuildMissingServer(t *testing.T) {
	for _, tc := range []struct{ name, script string }{
		{"ordinary", ""}, {"script", "sample"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := conf.DNSConfig{Script: tc.script, Servers: []*conf.NameServerConfig{nil}}
			if _, err := cfg.Build(); err == nil {
				t.Fatal("missing server accepted")
			}
		})
	}
}

func TestBuildRejectsNullEntries(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cfg   conf.Buildable
		input string
	}{
		{"certificate", new(conf.TLSConfig), `{"certificates":[null]}`},
		{"http user", new(conf.HTTPServerConfig), `{"accounts":[null]}`},
		{"socks user", new(conf.SocksServerConfig), `{"users":[null]}`},
		{"trojan user", new(conf.TrojanServerConfig), `{"clients":[null]}`},
		{"trojan fallback", new(conf.TrojanServerConfig), `{"fallbacks":[null]}`},
		{"vless fallback", new(conf.VLessInboundConfig), `{"decryption":"none","fallbacks":[null]}`},
		{"shadowsocks user", new(conf.ShadowsocksServerConfig), `{"clients":[null]}`},
		{"hysteria user", new(conf.HysteriaServerConfig), `{"version":2,"users":[null]}`},
		{"masque user", new(conf.MasqueServerConfig), `{"users":[null]}`},
		{"http server", new(conf.HTTPClientConfig), `{"servers":[null]}`},
		{"socks server", new(conf.SocksClientConfig), `{"servers":[null]}`},
		{"trojan server", new(conf.TrojanClientConfig), `{"servers":[null]}`},
		{"shadowsocks server", new(conf.ShadowsocksClientConfig), `{"servers":[null]}`},
		{"vless receiver", new(conf.VLessOutboundConfig), `{"vnext":[null]}`},
		{"vmess receiver", new(conf.VMessOutboundConfig), `{"vnext":[null]}`},
		{"noise", new(conf.FreedomConfig), `{"noises":[null]}`},
		{"final rule", new(conf.FreedomConfig), `{"finalRules":[null]}`},
		{"dns rule", new(conf.DNSOutboundConfig), `{"rules":[null]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := json.Unmarshal([]byte(tc.input), tc.cfg); err != nil {
				t.Fatal("unexpected decode failure")
			}
			if _, err := tc.cfg.Build(); err == nil {
				t.Fatal("null entry accepted")
			}
		})
	}
}

func TestWireGuardMissingPeer(t *testing.T) {
	var peer *conf.WireGuardPeerConfig
	if _, err := peer.Build(); err == nil {
		t.Fatal("null peer accepted")
	}
}

func TestStableMapValidation(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cfg   conf.Buildable
		first string
	}{
		{"headers", &conf.MasqueConfig{Headers: map[string]string{"Host": "", "Capsule-Protocol": ""}}, "Capsule-Protocol"},
		{"port map", &conf.DokodemoConfig{PortMap: map[string]string{"2": "second", "1": "first"}}, "first"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for range 32 {
				if _, err := tc.cfg.Build(); err == nil || !strings.Contains(err.Error(), tc.first) {
					t.Fatal("expected error for first key in lexical order")
				}
			}
		})
	}
}

func TestPortListBounds(t *testing.T) {
	for _, tc := range []struct {
		name  string
		input string
		want  []conf.PortRange
	}{
		{"numeric overflow", "65536", nil},
		{"large number", "4294967295", nil},
		{"reversed", `"80,10-9"`, nil},
		{"overflow in list", `"1-65536"`, nil},
		{"numeric max", "65535", []conf.PortRange{{From: 65535, To: 65535}}},
		{"range boundaries", `"1-1, 2-65535"`, []conf.PortRange{{From: 1, To: 1}, {From: 2, To: 65535}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var list conf.PortList
			err := json.Unmarshal([]byte(tc.input), &list)
			if tc.want == nil {
				if err == nil {
					t.Fatal("invalid port list accepted")
				}
			} else if err != nil || !slices.Equal(list.Range, tc.want) {
				t.Fatal("unexpected port list")
			}
		})
	}
}
