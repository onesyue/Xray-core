package router_test

import (
	"testing"

	"github.com/xtls/xray-core/app/router"
	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
)

func TestBuildConditionInvalid(t *testing.T) {
	for name, rule := range map[string]*router.RoutingRule{
		"nil":              nil,
		"attribute":        {Attributes: map[string]string{"X-Test": "["}},
		"negative network": {Networks: []net.Network{-1}},
		"large network":    {Networks: []net.Network{net.Network_TCP, 8}},
		"nil port":         {PortList: &net.PortList{Range: []*net.PortRange{nil}}},
		"wrapped port":     {SourcePortList: &net.PortList{Range: []*net.PortRange{{From: 65537, To: 65537}}}},
		"reversed range":   {LocalPortList: &net.PortList{Range: []*net.PortRange{{From: 2, To: 1}}}},
		"nil domain":       {Domain: []*geodata.DomainRule{nil}},
		"empty domain":     {Domain: []*geodata.DomainRule{{}}},
		"empty IP":         {Ip: []*geodata.IPRule{{}}},
		"nil CIDR":         {SourceIp: []*geodata.IPRule{{Value: &geodata.IPRule_Custom{Custom: &geodata.CIDRRule{}}}}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := rule.BuildCondition(); err == nil {
				t.Fatal("expected a compilation error")
			}
		})
	}
}

func TestNetworkMatcherBounds(t *testing.T) {
	m := router.NewNetworkMatcher([]net.Network{-1, net.Network_TCP, 8})
	for _, network := range []net.Network{-1, net.Network_TCP, 8} {
		ctx := withOutbound(&session.Outbound{Target: net.Destination{Network: network}})
		if m.Apply(ctx) != (network == net.Network_TCP) {
			t.Errorf("unexpected match result for network %d", network)
		}
	}
}

func TestFailedReloadPreservesRules(t *testing.T) {
	r := new(router.Router)
	config := &router.Config{Rule: []*router.RoutingRule{{
		RuleTag: "original", Networks: []net.Network{net.Network_TCP},
	}}}
	if err := r.Init(t.Context(), config, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []*router.Config{
		nil,
		{Rule: []*router.RoutingRule{{Attributes: map[string]string{"Host": "("}}}},
		{Rule: []*router.RoutingRule{nil}},
		{BalancingRule: []*router.BalancingRule{nil}},
		{BalancingRule: []*router.BalancingRule{{Strategy: "leastload"}}},
	} {
		if err := r.ReloadRules(bad, false); err == nil {
			t.Fatal("accepted invalid reload")
		}
		if rules := r.ListRule(); len(rules) != 1 || rules[0].GetRuleTag() != "original" {
			t.Fatal("failed reload changed active rules")
		}
	}
}
