package conf_test

import (
	"bytes"
	"encoding/json"
	"net/netip"
	"os"
	"slices"
	"strings"
	"testing"

	. "github.com/xtls/xray-core/infra/conf"
)

func checkLint(t *testing.T, input string, want ...Diagnostic) {
	t.Helper()
	data := []byte(input)
	got := LintJSON(data)
	if string(data) != input {
		t.Fatal("lint modified input")
	}
	if !slices.Equal(got, want) {
		t.Fatalf("unexpected diagnostics or order (got %d, want %d)", len(got), len(want))
	}
}

func TestLintJSONReferences(t *testing.T) {
	checkLint(t, `{
		"inbounds":[{"tag":"same"},{"tag":"same"},{},{}],
		"outbounds":[{"tag":"same"},{"tag":"same"},{"tag":"next"}],
		"routing":{
			"balancers":[
				{"tag":"same","selector":["ne","missing"],"fallbackTag":"other"},
				{"tag":"same","selector":"same"}
			],
			"rules":[
				{"ruleTag":"r","outboundTag":"absent"},
				{"ruleTag":"r","balancerTag":"next"},
				{"balancerTag":"same"},
				{"outboundTag":"NEXT"}
			]
		},
		"geodata":{"outbound":"unknown"}
	}`,
		Diagnostic{Code: DuplicateTag, Path: "$.inbounds[1].tag"},
		Diagnostic{Code: DuplicateTag, Path: "$.outbounds[1].tag"},
		Diagnostic{Code: DuplicateTag, Path: "$.routing.balancers[1].tag"},
		Diagnostic{Code: DanglingOutbound, Path: "$.geodata.outbound"},
		Diagnostic{Code: DanglingOutbound, Path: "$.routing.balancers[0].selector[1]"},
		Diagnostic{Code: DanglingOutbound, Path: "$.routing.balancers[0].fallbackTag"},
		Diagnostic{Code: DanglingOutbound, Path: "$.routing.rules[0].outboundTag"},
		Diagnostic{Code: DuplicateTag, Path: "$.routing.rules[1].ruleTag"},
		Diagnostic{Code: DanglingBalancer, Path: "$.routing.rules[1].balancerTag"},
		Diagnostic{Code: DanglingOutbound, Path: "$.routing.rules[3].outboundTag"},
	)
}

func TestLintJSONForwardAndInternalReferences(t *testing.T) {
	checkLint(t, `{
		"routing":{
			"rules":[
				{"outboundTag":"control"},{"outboundTag":"Metrics"},
				{"outboundTag":"portal"},{"balancerTag":"group"}
			],
			"balancers":[{"tag":"group","selector":"edge,local","fallbackTag":"local"}]
		},
		"api":{"tag":"control"},
		"metrics":{"listen":"sample"},
		"inbounds":[{"tag":"local","port":"1, 2-65535","protocol":"vless","settings":{"clients":[{"reverse":{"tag":"portal"}}]}}],
		"outbounds":[
			{"tag":"local","streamSettings":{"sockopt":{"dialerProxy":"edge-2"}}},
			{"tag":"edge-2","settings":{"port":65535}}
		]
	}`)
}

func TestLintJSONPorts(t *testing.T) {
	checkLint(t, `{
		"inbounds":[{"port":0},{"port":"80,9-8"},{"port":65536},{"port":"1-"},{"port":-1},{"port":1.5}],
		"outbounds":[
			{"settings":{"servers":[{"port":65536}]}},
			{"settings":{"vnext":[{"port":-1}]}},
			{"settings":{"port":0},"streamSettings":{"port":70000}},
			{"settings":{"finalRules":[{"port":"-2"}]}}
		],
		"routing":{"rules":[{"outboundTag":"ok","port":"2-1","sourcePort":"0","localPort":true,"vlessRoute":65536}]}
	}`,
		Diagnostic{Code: InvalidPort, Path: "$.inbounds[0].port"},
		Diagnostic{Code: InvalidPort, Path: "$.inbounds[1].port"},
		Diagnostic{Code: InvalidPort, Path: "$.inbounds[2].port"},
		Diagnostic{Code: InvalidPort, Path: "$.inbounds[3].port"},
		Diagnostic{Code: InvalidPort, Path: "$.inbounds[4].port"},
		Diagnostic{Code: InvalidPort, Path: "$.inbounds[5].port"},
		Diagnostic{Code: InvalidPort, Path: "$.outbounds[0].settings.servers[0].port"},
		Diagnostic{Code: InvalidPort, Path: "$.outbounds[1].settings.vnext[0].port"},
		Diagnostic{Code: InvalidPort, Path: "$.outbounds[2].settings.port"},
		Diagnostic{Code: InvalidPort, Path: "$.outbounds[2].streamSettings.port"},
		Diagnostic{Code: InvalidPort, Path: "$.outbounds[3].settings.finalRules[0].port"},
		Diagnostic{Code: DanglingOutbound, Path: "$.routing.rules[0].outboundTag"},
		Diagnostic{Code: InvalidPort, Path: "$.routing.rules[0].port"},
		Diagnostic{Code: InvalidPort, Path: "$.routing.rules[0].sourcePort"},
		Diagnostic{Code: InvalidPort, Path: "$.routing.rules[0].localPort"},
		Diagnostic{Code: InvalidPort, Path: "$.routing.rules[0].vlessRoute"},
	)
}

func TestLintJSONEffectiveFields(t *testing.T) {
	checkLint(t, `{
		"outbounds":[{"protocol":"dns","tag":"resolver","settings":{"port":0,"rewritePort":53}}],
		"routing":{"rules":[{"outboundTag":"resolver","sourceIP":["geoip:private"],"source":"ignored/99"}]}
	}`)
}

func TestLintJSONCIDRs(t *testing.T) {
	replace := strings.NewReplacer("V4", netip.AddrFrom4([4]byte{}).String(), "V6", netip.AddrFrom16([16]byte{}).String())
	checkLint(t, replace.Replace(`{
		"inbounds":[{"sniffing":{"ipsExcluded":["V4/33"]}}],
		"outbounds":[{"tag":"ok","sendThrough":"V6/129","settings":{"finalRules":[{"ip":"V4/-1"}]}}],
		"routing":{"rules":[{
			"outboundTag":"ok","ip":["geoip:private","ext:file/name:group","V4/33"],
			"sourceIP":"V6/128,V6/129","localIP":"invalid/0"
		},{"outboundTag":"ok","source":"V4/32/1"}]},
		"fakeDns":[{"ipPool":"V4/0"},{"ipPool":"V6/"}]
	}`),
		Diagnostic{Code: InvalidCIDR, Path: "$.inbounds[0].sniffing.ipsExcluded[0]"},
		Diagnostic{Code: InvalidCIDR, Path: "$.outbounds[0].sendThrough"},
		Diagnostic{Code: InvalidCIDR, Path: "$.outbounds[0].settings.finalRules[0].ip[0]"},
		Diagnostic{Code: InvalidCIDR, Path: "$.routing.rules[0].ip[2]"},
		Diagnostic{Code: InvalidCIDR, Path: "$.routing.rules[0].sourceIP[1]"},
		Diagnostic{Code: InvalidCIDR, Path: "$.routing.rules[0].localIP[0]"},
		Diagnostic{Code: InvalidCIDR, Path: "$.routing.rules[1].source[0]"},
		Diagnostic{Code: InvalidCIDR, Path: "$.fakeDns[1].ipPool"},
	)
	checkLint(t, replace.Replace(`{
		"outbounds":[{"tag":"ok","sendThrough":"V6/0"}],
		"routing":{"rules":[{"outboundTag":"ok","ip":["V4","V6","V4/32","V6/128"]}]},
		"fakeDns":{"ipPool":"V4/32"}
	}`))
}

func TestLintJSONTransportSecurity(t *testing.T) {
	for _, tc := range []struct {
		name     string
		stream   string
		conflict bool
	}{
		{"none", `{}`, false},
		{"default TLS", `{"security":"TLS"}`, false},
		{"default network", `{"security":"reality","realitySettings":{}}`, false},
		{"method overrides network", `{"method":"XHTTP","network":"ws","security":"reality","realitySettings":{}}`, false},
		{"ignored TLS settings", `{"security":"none","tlsSettings":{}}`, true},
		{"ignored reality settings", `{"security":"tls","realitySettings":{}}`, true},
		{"missing reality settings", `{"security":"reality"}`, true},
		{"incompatible network", `{"network":"ws","security":"reality","realitySettings":{}}`, true},
		{"conflicting settings", `{"security":"reality","realitySettings":{},"tlsSettings":{}}`, true},
		{"reversed TLS bounds", `{"security":"tls","tlsSettings":{"minVersion":"1.3","maxVersion":"1.2"}}`, true},
		{"TLS bounds", `{"security":"tls","tlsSettings":{"minVersion":"1.2","maxVersion":"1.3"}}`, false},
		{"wrong protocol", `{"network":"masque","security":"tls"}`, true},
		{"removed security", `{"security":"xtls"}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := `{"inbounds":[{"protocol":"http","streamSettings":` + tc.stream + `}]}`
			if tc.conflict {
				checkLint(t, input, Diagnostic{Code: TransportSecurityConflict, Path: "$.inbounds[0].streamSettings"})
			} else {
				checkLint(t, input)
			}
		})
	}
}

func TestLintJSONOfflineAndRedacted(t *testing.T) {
	const key = "XRAY_TEST_LINT_OFFLINE"
	t.Setenv(key, "unchanged")
	const input = `{
		"env":{"XRAY_TEST_LINT_OFFLINE":"changed"},
		"inbounds":[{"port":"env:XRAY_TEST_LINT_OFFLINE"}],
		"outbounds":[{"tag":"sample","settings":{"password":"sample"},"streamSettings":{
			"tlsSettings":{"serverName":"sample","certificates":[{"certificateFile":"sample"}]},
			"sockopt":{"dialerProxy":"sample-other"}
		}}],
		"routing":{"rules":[{"outboundTag":"sample-other","ip":"sample/90","port":"sample"}]}
	}`
	const expected = `[{"code":"dangling_outbound","path":"$.outbounds[0].streamSettings.sockopt.dialerProxy"},{"code":"transport_security_conflict","path":"$.outbounds[0].streamSettings"},{"code":"dangling_outbound","path":"$.routing.rules[0].outboundTag"},{"code":"invalid_port","path":"$.routing.rules[0].port"},{"code":"invalid_cidr","path":"$.routing.rules[0].ip[0]"}]`
	data := []byte(input)
	for range 8 {
		got, err := json.Marshal(LintJSON(data))
		if err != nil || !bytes.Equal(got, []byte(expected)) {
			t.Fatal("unexpected diagnostic payload")
		}
	}
	if os.Getenv(key) != "unchanged" || string(data) != input {
		t.Fatal("lint changed environment or input")
	}
}

func TestLintJSONMalformed(t *testing.T) {
	checkLint(t, `{"reverse":{"portals":[{"tag":"old"}]},"routing":{"rules":[{"outboundTag":"old"}]}}`,
		Diagnostic{Code: InvalidConfig, Path: "$.reverse"},
		Diagnostic{Code: DanglingOutbound, Path: "$.routing.rules[0].outboundTag"},
	)
	for _, tc := range []struct{ name, input string }{
		{"empty", ""}, {"null", "null"}, {"array", "[]"}, {"truncated", `{"sample":`},
		{"trailing", "{} {}"}, {"wrong type", `{"inbounds":"sample"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkLint(t, tc.input, Diagnostic{Code: InvalidConfig, Path: "$"})
		})
	}
	checkLint(t, `{"inbounds":[null],"outbounds":[null],"routing":{"balancers":[null],"rules":[null,{}]},"fakeDns":[null]}`,
		Diagnostic{Code: InvalidConfig, Path: "$.inbounds[0]"},
		Diagnostic{Code: InvalidConfig, Path: "$.outbounds[0]"},
		Diagnostic{Code: InvalidConfig, Path: "$.routing.balancers[0]"},
		Diagnostic{Code: InvalidConfig, Path: "$.routing.rules[0]"},
		Diagnostic{Code: InvalidConfig, Path: "$.routing.rules[1]"},
		Diagnostic{Code: InvalidConfig, Path: "$.fakeDns[0]"},
	)
}
