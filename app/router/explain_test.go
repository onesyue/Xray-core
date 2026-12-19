package router

import (
	"errors"
	"net/http"
	"slices"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	routing_session "github.com/xtls/xray-core/features/routing/session"
)

type unexpectedWebhook struct{ t *testing.T }

func (h unexpectedWebhook) RoundTrip(*http.Request) (*http.Response, error) {
	h.t.Error("offline evaluation fired a webhook")
	return nil, errors.New("unexpected webhook")
}

func TestExplainRulesOffline(t *testing.T) {
	ips, err := geodata.ParseIPRules([]string{"192.0.2.0/24"})
	if err != nil {
		t.Fatal(err)
	}
	domains, err := geodata.ParseDomainRules([]string{"full:example.org"}, geodata.Domain_Substr)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &Config{
		DomainStrategy: Config_IpOnDemand,
		BalancingRule:  []*BalancingRule{{Tag: "pool", Strategy: "roundrobin"}},
		Rule: []*RoutingRule{
			{Networks: []net.Network{net.Network_TCP}, SourcePortList: &net.PortList{Range: []*net.PortRange{net.SinglePortRange(80)}}},
			{RuleTag: "cidr", Ip: ips},
			{RuleTag: "app", Process: []string{"curl"}},
			{RuleTag: "site", TargetTag: &RoutingRule_Tag{Tag: "direct"}, Domain: domains,
				Attributes: map[string]string{"X-Test": "^ok$"}, Webhook: &WebhookConfig{Url: "http://example.invalid/"}},
			{TargetTag: &RoutingRule_BalancingTag{BalancingTag: "pool"}, Networks: []net.Network{net.Network_TCP}},
		},
	}
	r := new(Router)
	// No DNS client or outbound manager is available offline.
	if err := r.Init(t.Context(), cfg, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	(*r.rules.Load())[3].Webhook.client.Transport = unexpectedWebhook{t}
	ctx := &routing_session.Context{
		Outbound: &session.Outbound{Target: net.TCPDestination(net.DomainAddress("EXAMPLE.ORG"), 443)},
		Content:  &session.Content{Attributes: map[string]string{"x-test": "ok"}},
	}
	want := []RuleExplanation{
		{Result: RuleNotMatched, Condition: "sourcePort"},
		{RuleTag: "cidr", Result: RuleIndeterminate, Condition: "ip"},
		{RuleTag: "app", Result: RuleIndeterminate, Condition: "process"},
		{RuleTag: "site", OutboundTag: "direct", Result: RuleMatched},
		{BalancerTag: "pool", Result: RuleMatched},
	}
	got, err := r.ExplainRules(ctx)
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("got %+v, %v, want %+v", got, err, want)
	}
	got[3].RuleTag = "changed"
	ctx.Content.SkipDNSResolve = true
	want[1].Result = RuleNotMatched
	got, err = r.ExplainRules(ctx)
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("got %+v, %v, want %+v", got, err, want)
	}
}

func TestExplainRulesInvalidInput(t *testing.T) {
	r := new(Router)
	if _, err := r.ExplainRules(nil); err == nil {
		t.Fatal("accepted nil session")
	}
	r.script = &scriptEngine{}
	if _, err := r.ExplainRules(&routing_session.Context{}); err == nil {
		t.Fatal("expected script routing to be unavailable offline")
	}
}

func TestExplainRulesConcurrentReload(t *testing.T) {
	config := func(tag string) *Config {
		return &Config{
			BalancingRule: []*BalancingRule{{Tag: tag}},
			Rule: []*RoutingRule{{
				RuleTag: tag, Networks: []net.Network{net.Network_TCP},
				TargetTag: &RoutingRule_BalancingTag{BalancingTag: tag},
			}},
		}
	}
	r := new(Router)
	if err := r.Init(t.Context(), config("a"), nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 100 {
			if err := r.ReloadRules(config([]string{"a", "b"}[i%2]), false); err != nil {
				t.Error(err)
				return
			}
		}
	})
	defer wg.Wait()
	for range 100 {
		got, err := r.ExplainRules(&routing_session.Context{})
		if err != nil || len(got) != 1 || got[0].RuleTag != got[0].BalancerTag || got[0].Condition != "network" {
			t.Fatalf("inconsistent rule snapshot: %+v, %v", got, err)
		}
	}
}

func TestExplainRulesSniffedDomain(t *testing.T) {
	ips, err := geodata.ParseIPRules([]string{"192.0.2.0/24"})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		strategy Config_DomainStrategy
		ip       string
		want     RuleResult
	}{
		{Config_IpOnDemand, "192.0.2.1", RuleIndeterminate},
		{Config_IpOnDemand, "192.0.3.1", RuleIndeterminate},
		{Config_IpIfNonMatch, "192.0.2.1", RuleMatched},
		{Config_IpIfNonMatch, "192.0.3.1", RuleIndeterminate},
		{Config_AsIs, "192.0.3.1", RuleNotMatched},
	} {
		r := new(Router)
		cfg := &Config{DomainStrategy: tc.strategy, Rule: []*RoutingRule{{Ip: ips}}}
		if err := r.Init(t.Context(), cfg, nil, nil, nil); err != nil {
			t.Fatal(err)
		}
		ctx := &routing_session.Context{Outbound: &session.Outbound{
			Target:      net.TCPDestination(net.ParseAddress(tc.ip), 443),
			RouteTarget: net.TCPDestination(net.DomainAddress("example.org"), 443),
		}}
		got, err := r.ExplainRules(ctx)
		if err != nil || len(got) != 1 || got[0].Result != tc.want {
			t.Errorf("%v with %s: got %+v, %v, want %s", tc.strategy, tc.ip, got, err, tc.want)
		}
	}
}
