package router_test

import (
	"path/filepath"
	"sync"
	"testing"

	. "github.com/xtls/xray-core/app/router"
	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	routing_session "github.com/xtls/xray-core/features/routing/session"
)

func TestEmptyMatcherRules(t *testing.T) {
	if _, err := (&RoutingRule{}).BuildCondition(); err == nil {
		t.Error("compiled a rule without conditions")
	}
	if _, err := NewDomainMatcher(nil); err == nil {
		t.Error("compiled an empty domain list")
	}
	if _, err := NewIPMatcher(nil, MatcherAsType_Target); err == nil {
		t.Error("compiled an empty IP list")
	}
}

func TestInvalidPortMatcher(t *testing.T) {
	ctx := withOutbound(&session.Outbound{Target: net.TCPDestination(net.DomainAddress("example.test"), 443)})
	for _, tc := range []struct {
		name   string
		ranges []*net.PortRange
	}{
		{"empty", nil},
		{"overflow", []*net.PortRange{{From: 65536 + 443, To: 65536 + 443}}},
		{"reversed after valid", []*net.PortRange{net.SinglePortRange(443), {From: 2, To: 1}}},
		{"nil after valid", []*net.PortRange{net.SinglePortRange(443), nil}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ports := &net.PortList{Range: tc.ranges}
			if _, err := (&RoutingRule{PortList: ports}).BuildCondition(); err == nil {
				t.Error("compiled invalid port list")
			}
			if NewPortMatcher(ports, MatcherAsType_Target).Apply(ctx) {
				t.Error("invalid port list matched port 443")
			}
		})
	}
}

func TestPortMatcherSelectors(t *testing.T) {
	ctx := matcherContext("example.test", "192.0.2.1", 443)
	ctx.Inbound.Local = net.TCPDestination(net.ParseAddress("127.0.0.1"), 65535)
	ctx.Inbound.VlessRoute = 0
	for _, tc := range []struct {
		name     string
		selector MatcherAsType
		port     net.Port
	}{
		{"target", MatcherAsType_Target, 443},
		{"source", MatcherAsType_Source, 1234},
		{"local", MatcherAsType_Local, 65535},
		{"VLESS", MatcherAsType_VlessRoute, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			list := &net.PortList{Range: []*net.PortRange{net.SinglePortRange(tc.port)}}
			m := NewPortMatcher(list, tc.selector)
			list.Range[0].From, list.Range[0].To = 1, 1
			if !m.Apply(ctx) {
				t.Errorf("lost port %d after editing the input list", tc.port)
			}
		})
	}
}

func TestInvalidMatcherSelector(t *testing.T) {
	ips, err := geodata.ParseIPRules([]string{"192.0.2.0/24"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewIPMatcher(ips, MatcherAsType_VlessRoute); err == nil {
		t.Error("accepted port-only selector for IP")
	}
	ports := &net.PortList{Range: []*net.PortRange{net.SinglePortRange(0)}}
	if NewPortMatcher(ports, MatcherAsType(255)).Apply(withBackground()) {
		t.Error("unknown port selector matched")
	}
}

func TestIPMatcherInvalidCIDR(t *testing.T) {
	for _, tc := range []struct {
		name string
		cidr *geodata.CIDR
	}{
		{"bad length", &geodata.CIDR{Ip: make([]byte, 5), Prefix: 8}},
		{"IPv6 overflow", &geodata.CIDR{Ip: make([]byte, 16), Prefix: 129}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rule := &geodata.IPRule{Value: &geodata.IPRule_Custom{Custom: &geodata.CIDRRule{Cidr: tc.cidr}}}
			if _, err := NewIPMatcher([]*geodata.IPRule{rule}, MatcherAsType_Target); err == nil {
				t.Error("accepted invalid CIDR")
			}
		})
	}
}

func matcherRule(t testing.TB) *RoutingRule {
	t.Helper()
	domains, err := geodata.ParseDomainRules([]string{"domain:Example.Test", "domain:example.test"}, geodata.Domain_Substr)
	if err != nil {
		t.Fatal(err)
	}
	ips, err := geodata.ParseIPRules([]string{"192.0.2.0/24", "2001:db8::/32"})
	if err != nil {
		t.Fatal(err)
	}
	return &RoutingRule{
		Domain:   domains,
		SourceIp: ips,
		PortList: &net.PortList{Range: []*net.PortRange{{From: 443, To: 444}, net.SinglePortRange(443), net.SinglePortRange(65535)}},
	}
}

func matcherContext(host, source string, port net.Port) *routing_session.Context {
	return &routing_session.Context{
		Inbound:  &session.Inbound{Source: net.TCPDestination(net.ParseAddress(source), 1234)},
		Outbound: &session.Outbound{Target: net.TCPDestination(net.DomainAddress(host), port)},
	}
}

func TestMatcherRuleSnapshot(t *testing.T) {
	// Reload may also rebuild live geosite matchers from other tests.
	t.Setenv("xray.location.asset", filepath.Join("..", "..", "resources"))
	rule := matcherRule(t)
	domains, err := NewDomainMatcher(rule.Domain)
	if err != nil {
		t.Fatal(err)
	}
	ips, err := NewIPMatcher(rule.SourceIp, MatcherAsType_Source)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range rule.Domain {
		d.GetCustom().Value = "changed.test"
	}
	rule.SourceIp[0].GetCustom().Cidr.Ip[0] = 10
	ctx := matcherContext("API.example.test", "192.0.2.1", 444)
	if !domains.Apply(ctx) || !ips.Apply(ctx) {
		t.Fatal("configuration edits changed a live matcher")
	}
	if err := geodata.DomainReg.Reload(); err != nil {
		t.Fatal(err)
	}
	if !domains.Apply(ctx) {
		t.Error("domain reload picked up a caller edit")
	}
	if err := geodata.IPReg.Reload(); err != nil {
		t.Fatal(err)
	}
	if !ips.Apply(ctx) {
		t.Error("IP reload picked up a caller edit")
	}
}

var matcherCases = []struct {
	name, host, source string
	port               net.Port
	want               bool
}{
	{"IPv4", "API.Example.Test", "192.0.2.255", 443, true},
	{"IPv6", "example.test", "2001:db8::1", 65535, true},
	{"port miss", "example.test", "192.0.2.1", 445, false},
	{"IP miss", "example.test", "192.0.3.0", 444, false},
	{"domain miss", "badexample.test", "192.0.2.1", 444, false},
}

func TestConcurrentMatcherReads(t *testing.T) {
	cond, err := matcherRule(t).BuildCondition()
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for _, tc := range matcherCases {
		wg.Go(func() {
			ctx := matcherContext(tc.host, tc.source, tc.port)
			for range 500 {
				if got := cond.Apply(ctx); got != tc.want {
					t.Errorf("%s: got %t, want %t", tc.name, got, tc.want)
					return
				}
			}
		})
	}
	wg.Wait()
}

func BenchmarkRuleMatcher(b *testing.B) {
	cond, err := matcherRule(b).BuildCondition()
	if err != nil {
		b.Fatal(err)
	}
	for _, tc := range matcherCases {
		b.Run(tc.name, func(b *testing.B) {
			ctx := matcherContext(tc.host, tc.source, tc.port)
			b.ReportAllocs()
			for b.Loop() {
				if cond.Apply(ctx) != tc.want {
					b.Fatal("unexpected match result")
				}
			}
		})
	}
}
