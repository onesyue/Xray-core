package router

import (
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	routing_session "github.com/xtls/xray-core/features/routing/session"
)

func TestInvalidReloadPreservesRoute(t *testing.T) {
	ctx := &routing_session.Context{Outbound: &session.Outbound{Target: net.TCPDestination(net.DomainAddress("test.invalid"), 80)}}
	good := &Config{Rule: []*RoutingRule{{
		Networks: []net.Network{net.Network_TCP}, TargetTag: &RoutingRule_Tag{Tag: "original"},
	}}}
	r := new(Router)
	if err := r.Init(t.Context(), good, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	for name, rule := range map[string]*RoutingRule{
		"attributes":       {Attributes: map[string]string{"key": "["}},
		"negative network": {Networks: []net.Network{-1}},
		"large network":    {Networks: []net.Network{net.Network_TCP, 8}},
		"empty domain":     {Domain: []*geodata.DomainRule{nil}},
		"empty IP":         {Ip: []*geodata.IPRule{nil}},
		"invalid prefix":   {LocalIp: []*geodata.IPRule{{Value: &geodata.IPRule_Custom{Custom: &geodata.CIDRRule{Cidr: &geodata.CIDR{Ip: make([]byte, 4), Prefix: 33}}}}}},
		"missing prefix":   {SourceIp: []*geodata.IPRule{{Value: &geodata.IPRule_Custom{Custom: &geodata.CIDRRule{}}}}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := r.ReloadRules(&Config{Rule: []*RoutingRule{rule}}, false); err == nil {
				t.Fatal("accepted invalid rule")
			}
		})
	}
	if err := r.ReloadRules(&Config{BalancingRule: []*BalancingRule{{Strategy: "leastload"}}}, false); err == nil {
		t.Fatal("accepted missing strategy settings")
	}
	if route, err := r.PickRoute(ctx); err != nil || route.GetOutboundTag() != "original" {
		t.Fatal("failed reload replaced the active route")
	}
}

func TestNetworkMatcherBounds(t *testing.T) {
	m := NewNetworkMatcher([]net.Network{-1, net.Network_TCP, 8})
	for _, n := range []net.Network{-1, net.Network_TCP, net.Network_UDP, 8} {
		ctx := &routing_session.Context{Outbound: &session.Outbound{Target: net.Destination{Network: n}}}
		if m.Apply(ctx) != (n == net.Network_TCP) {
			t.Fatal("unexpected network match")
		}
	}
}

type webhookTransport struct {
	started chan struct{}
	release chan struct{}
	calls   atomic.Int32
}

func (w *webhookTransport) RoundTrip(*http.Request) (*http.Response, error) {
	if w.calls.Add(1) == 1 {
		close(w.started)
		<-w.release
	}
	return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
}

func TestReloadDrainsWebhook(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := new(Router)
		config := &Config{Rule: []*RoutingRule{{Networks: []net.Network{net.Network_TCP}, Webhook: &WebhookConfig{Url: "https://test.invalid"}}}}
		if err := r.Init(t.Context(), config, nil, nil, nil); err != nil {
			t.Fatal(err)
		}
		h := (*r.rules.Load())[0].Webhook
		transport := &webhookTransport{started: make(chan struct{}), release: make(chan struct{})}
		h.client.Transport = transport
		ctx := &routing_session.Context{}
		h.Fire(ctx, "first")
		<-transport.started
		done := make(chan error, 1)
		go func() { done <- r.ReloadRules(&Config{}, false) }()
		synctest.Wait()
		if len(done) != 0 {
			t.Error("reload returned before the pending post finished")
		}
		// A route selected before replacement may still reference the old notifier.
		var wg sync.WaitGroup
		for range 16 {
			wg.Go(func() { h.Fire(ctx, "late") })
		}
		close(transport.release)
		wg.Wait()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		h.Close()
		if transport.calls.Load() != 1 {
			t.Fatal("retired notifier accepted a post")
		}
	})
}

type webhookContext struct{ routing_session.Context }

func (*webhookContext) GetUser() string { return "synthetic" }

func TestWebhookDeduplicationExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, err := NewWebhookNotifier(&WebhookConfig{Url: "https://test.invalid", Deduplication: 1})
		if err != nil {
			t.Fatal(err)
		}
		transport := &webhookTransport{started: make(chan struct{}), release: make(chan struct{})}
		close(transport.release)
		h.client.Transport = transport
		for range 2 {
			var wg sync.WaitGroup
			for range 16 {
				wg.Go(func() { h.Fire(&webhookContext{}, "out") })
			}
			wg.Wait()
			<-time.After(time.Second) // virtual clock
		}
		h.Close()
		if transport.calls.Load() != 2 {
			t.Fatal("expected one post per deduplication interval")
		}
	})
}
