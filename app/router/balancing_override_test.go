package router

import (
	"slices"
	"sync"
	"testing"

	"github.com/xtls/xray-core/features/outbound"
)

type overrideTestManager struct {
	outbound.Manager
	selectTags func([]string) []string
}

func (m overrideTestManager) Select(selectors []string) []string {
	return m.selectTags(selectors)
}

func TestBalancerOverrideSnapshot(t *testing.T) {
	tags := []string{"", "one", "", "two"}
	calls := 0
	manager := overrideTestManager{selectTags: func(selectors []string) []string {
		calls++
		if !slices.Equal(selectors, []string{""}) {
			t.Fatalf("wildcard selector changed to %q", selectors)
		}
		return tags
	}}
	rule := &BalancingRule{
		Tag: "pool", Strategy: "roundrobin", OutboundSelector: []string{""}, FallbackTag: "backup",
	}
	b, err := rule.Build(manager, nil)
	if err != nil {
		t.Fatal(err)
	}
	rule.OutboundSelector[0] = "changed"
	r := new(Router)
	r.balancers.Store(&map[string]*Balancer{"pool": b})
	check := func(active bool) {
		t.Helper()
		before := calls
		got, err := r.OverrideSnapshot("pool")
		want := OverrideSnapshot{Active: active, HasFallback: true, Selectors: 1}
		if err != nil || got != want || calls != before {
			t.Fatalf("snapshot = %+v, %v, selector calls = %d, want %+v and no calls", got, err, calls-before, want)
		}
	}
	pick := func(want string) {
		t.Helper()
		if got, err := b.PickOutbound(); err != nil || got != want {
			t.Fatalf("pick = %q, %v, want %q", got, err, want)
		}
	}
	check(false)
	pick("one")
	if err := r.SetOverrideTarget("pool", "forced"); err != nil {
		t.Fatal(err)
	}
	check(true)
	pick("forced")
	if err := r.SetOverrideTarget("pool", ""); err != nil {
		t.Fatal(err)
	}
	check(false)
	pick("two")
	if !slices.Equal(tags, []string{"", "one", "", "two"}) {
		t.Fatalf("selector results mutated: %q", tags)
	}
	tags = nil
	b.override.Put("forced")
	pick("forced")
	b.override.Clear()
	pick("backup")
	b.fallbackTag = ""
	if got, err := b.PickOutbound(); got != "" || err == nil {
		t.Fatalf("empty candidates without fallback = %q, %v", got, err)
	}
}

func TestBalancerMissingInputs(t *testing.T) {
	for _, rule := range []*BalancingRule{
		nil, {Tag: "pool"}, {OutboundSelector: []string{"a"}}, {Tag: " ", OutboundSelector: []string{"a"}},
	} {
		if b, err := rule.Build(nil, nil); b != nil || err == nil {
			t.Fatalf("accepted invalid balancing rule %v", rule)
		}
	}
	r := new(Router)
	if _, err := r.OverrideSnapshot("missing"); err == nil {
		t.Fatal("uninitialized router returned a snapshot")
	}
	r.balancers.Store(&map[string]*Balancer{"": {}, "nil": nil})
	for _, tag := range []string{"", "nil", "missing"} {
		if err := r.SetOverrideTarget(tag, "forced"); err == nil {
			t.Fatalf("override accepted for %q", tag)
		}
		if _, err := r.GetOverrideTarget(tag); err == nil {
			t.Fatalf("override returned for %q", tag)
		}
		if _, err := r.GetPrincipleTarget(tag); err == nil {
			t.Fatalf("principle target returned for %q", tag)
		}
		if got, err := r.OverrideSnapshot(tag); err == nil || got != (OverrideSnapshot{}) {
			t.Fatalf("snapshot for %q = %+v, %v", tag, got, err)
		}
	}
}

func TestConcurrentBalancerOverrides(t *testing.T) {
	config := &Config{BalancingRule: []*BalancingRule{{
		Tag: "pool", Strategy: "roundrobin", OutboundSelector: []string{"normal"},
	}}}
	manager := overrideTestManager{selectTags: func(tags []string) []string { return tags }}
	r := new(Router)
	if err := r.Init(t.Context(), config, nil, manager, nil); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for _, target := range []string{"forced", ""} {
		wg.Go(func() {
			for range 500 {
				if err := r.SetOverrideTarget("pool", target); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Go(func() {
		for range 50 {
			if err := r.ReloadRules(config, false); err != nil {
				t.Error(err)
				return
			}
		}
	})
	for range 2 {
		wg.Go(func() {
			for range 500 {
				s, err := r.OverrideSnapshot("pool")
				if err != nil || s.Selectors != 1 || s.HasFallback {
					t.Errorf("snapshot = %+v, %v", s, err)
					return
				}
				if tag, err := r.GetOverrideTarget("pool"); err != nil || (tag != "" && tag != "forced") {
					t.Errorf("override = %q, %v", tag, err)
					return
				}
				b, err := r.lookupBalancer("pool")
				if err != nil {
					t.Error(err)
					return
				}
				if tag, err := b.PickOutbound(); err != nil || (tag != "normal" && tag != "forced") {
					t.Errorf("pick = %q, %v", tag, err)
					return
				}
			}
		})
	}
	wg.Wait()
}
