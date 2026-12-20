package router_test

import (
	"testing"

	. "github.com/xtls/xray-core/app/router"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/session"
)

func domainRule(t *testing.T, tag string, patterns ...string) *RoutingRule {
	t.Helper()
	rules, err := geodata.ParseDomainRules(patterns, geodata.Domain_Substr)
	if err != nil {
		t.Fatal(err)
	}
	return &RoutingRule{RuleTag: tag, TargetTag: &RoutingRule_Tag{Tag: "out-" + tag}, Domain: rules}
}

func TestDomainMatchBoundaries(t *testing.T) {
	for _, tc := range []struct {
		pattern string
		yes     string
		no      string
	}{
		{"domain:Example.Test", "WWW.example.test", "badexample.test"},
		{"domain:example.test", "EXAMPLE.TEST", "example.test.other"},
		{"full:Example.Test", "EXAMPLE.TEST", "www.example.test"},
		{"keyword:Example", "anEXAMPLE.test", "sample.test"},
		{`regexp:^api[0-9]+\.test$`, "API2.test", "www.api2.test"},
		{"dotless:", "LOCAL", "host.test"},
		{"dotless:LocAl", "MyLOCALhost", "local.test"},
		{"dotless:foo|bar", "foo|bar", "foo.example.test"},
	} {
		t.Run(tc.pattern, func(t *testing.T) {
			m, err := NewDomainMatcher(domainRule(t, "match", tc.pattern).Domain)
			if err != nil {
				t.Fatal(err)
			}
			if !m.ApplyDomain(tc.yes) || m.ApplyDomain(tc.no) || m.ApplyDomain("") || m.Apply(withBackground()) {
				t.Fatalf("want %q to match and %q and missing domains to fail", tc.yes, tc.no)
			}
		})
	}
}

func TestDomainRuleOrder(t *testing.T) {
	broad := domainRule(t, "broad", "domain:example.test")
	exact := domainRule(t, "exact", "full:api.example.test")
	r := new(Router)
	common.Must(r.Init(t.Context(), &Config{Rule: []*RoutingRule{broad}}, nil, nil, nil))
	defer func() { common.Must(r.Close()) }()

	check := func(host, want string) {
		t.Helper()
		ctx := withOutbound(&session.Outbound{Target: net.TCPDestination(net.DomainAddress(host), 443)})
		route, err := r.PickRoute(ctx)
		if want == "" {
			if err != common.ErrNoClue || route != nil {
				t.Fatalf("PickRoute(%q) = %v, %v, want no match", host, route, err)
			}
		} else if err != nil || route.GetRuleTag() != want || route.GetOutboundTag() != "out-"+want {
			t.Fatalf("PickRoute(%q) = %v, %v, want %q", host, route, err, want)
		}
	}
	common.Must(r.AddRule(serial.ToTypedMessage(&Config{Rule: []*RoutingRule{exact}}), true))
	check("API.example.test", "broad")
	check("badexample.test", "")
	common.Must(r.ReloadRules(&Config{Rule: []*RoutingRule{exact, broad}}, false))
	check("api.example.test", "exact")
	check("www.example.test", "broad")
	common.Must(r.RemoveRule("exact"))
	check("api.example.test", "broad")
	bad := domainRule(t, "bad", "keyword:example")
	bad.Attributes = map[string]string{"path": "["}
	if err := r.AddRule(serial.ToTypedMessage(&Config{Rule: []*RoutingRule{exact, bad}}), false); err == nil {
		t.Fatal("accepted malformed serialized rule")
	}
	check("api.example.test", "broad")
}

func TestInvalidNetworkDoesNotMatch(t *testing.T) {
	matcher := NewNetworkMatcher([]net.Network{-1, net.Network_TCP, 8})
	for _, n := range []net.Network{-1, net.Network_TCP, 8} {
		ctx := withOutbound(&session.Outbound{Target: net.Destination{Network: n}})
		if matcher.Apply(ctx) != (n == net.Network_TCP) {
			t.Errorf("unexpected network match for %d", n)
		}
	}
}

func TestMalformedRuleUpdate(t *testing.T) {
	old := domainRule(t, "old", "domain:example.test")
	first := domainRule(t, "first", "full:api.example.test")
	for _, tc := range []struct {
		name string
		edit func(*RoutingRule)
	}{
		{"missing target", func(r *RoutingRule) { r.TargetTag = nil }},
		{"blank target", func(r *RoutingRule) { r.TargetTag = &RoutingRule_Tag{Tag: " "} }},
		{"nil target", func(r *RoutingRule) { r.TargetTag = (*RoutingRule_BalancingTag)(nil) }},
		{"nil domain", func(r *RoutingRule) { r.Domain[0] = nil }},
		{"unset domain", func(r *RoutingRule) { r.Domain[0] = &geodata.DomainRule{} }},
		{"nil custom", func(r *RoutingRule) { r.Domain[0].Value = (*geodata.DomainRule_Custom)(nil) }},
		{"missing custom", func(r *RoutingRule) { r.Domain[0].Value = &geodata.DomainRule_Custom{} }},
		{"missing geosite", func(r *RoutingRule) { r.Domain[0].Value = &geodata.DomainRule_Geosite{} }},
		{"empty keyword", func(r *RoutingRule) { r.Domain[0].GetCustom().Value = "" }},
		{"unknown type", func(r *RoutingRule) { r.Domain[0].GetCustom().Type = 99 }},
		{"domain regexp", func(r *RoutingRule) { r.Domain = domainRule(t, "bad", "regexp:[").Domain }},
		{"attribute regexp", func(r *RoutingRule) { r.Attributes = map[string]string{"path": "["} }},
		{"negative network", func(r *RoutingRule) { r.Networks = []net.Network{-1} }},
		{"large network", func(r *RoutingRule) { r.Networks = []net.Network{8} }},
		{"nil port", func(r *RoutingRule) { r.PortList = &net.PortList{Range: []*net.PortRange{nil}} }},
		{"reversed ports", func(r *RoutingRule) { r.SourcePortList = &net.PortList{Range: []*net.PortRange{{From: 2, To: 1}}} }},
		{"overflow port", func(r *RoutingRule) { r.LocalPortList = &net.PortList{Range: []*net.PortRange{{To: 65536}}} }},
		{"nil IP", func(r *RoutingRule) { r.Ip = []*geodata.IPRule{nil} }},
		{"missing CIDR", func(r *RoutingRule) {
			r.SourceIp = []*geodata.IPRule{{Value: &geodata.IPRule_Custom{Custom: &geodata.CIDRRule{}}}}
		}},
		{"invalid prefix", func(r *RoutingRule) {
			cidr := &geodata.CIDR{Ip: make([]byte, 4), Prefix: 33}
			r.Ip = []*geodata.IPRule{{Value: &geodata.IPRule_Custom{Custom: &geodata.CIDRRule{Cidr: cidr}}}}
		}},
		{"missing geoip", func(r *RoutingRule) { r.LocalIp = []*geodata.IPRule{{Value: &geodata.IPRule_Geoip{}}} }},
		{"duplicate tag", func(r *RoutingRule) { r.RuleTag = first.RuleTag }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := domainRule(t, "bad", "keyword:example")
			tc.edit(bad)
			r := new(Router)
			common.Must(r.Init(t.Context(), &Config{Rule: []*RoutingRule{old}}, nil, nil, nil))
			defer func() { common.Must(r.Close()) }()
			for _, add := range []bool{false, true} {
				if err := r.ReloadRules(&Config{Rule: []*RoutingRule{first, bad}}, add); err == nil {
					t.Fatalf("accepted malformed rule (append=%v)", add)
				}
				if rules := r.ListRule(); len(rules) != 1 || rules[0].GetRuleTag() != "old" {
					t.Fatalf("failed reload changed rule list: %v", rules)
				}
				ctx := withOutbound(&session.Outbound{Target: net.TCPDestination(net.DomainAddress("api.example.test"), 443)})
				if route, err := r.PickRoute(ctx); err != nil || route.GetRuleTag() != "old" {
					t.Fatalf("failed reload changed route: %v, %v", route, err)
				}
			}
		})
	}
}

func TestNilRoutingInputs(t *testing.T) {
	if cond, err := (*RoutingRule)(nil).BuildCondition(); err == nil || cond != nil {
		t.Fatal("accepted nil rule")
	}
	r := new(Router)
	if err := r.Init(t.Context(), nil, nil, nil, nil); err == nil {
		t.Fatal("accepted nil config")
	}
	common.Must(r.Init(t.Context(), &Config{}, nil, nil, nil))
	defer func() { common.Must(r.Close()) }()
	for _, config := range []*Config{nil, {Rule: []*RoutingRule{nil}}, {BalancingRule: []*BalancingRule{nil}}} {
		if err := r.ReloadRules(config, true); err == nil {
			t.Fatalf("accepted invalid config %v", config)
		}
	}
}
