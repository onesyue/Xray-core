package stats_test

import (
	"sync"
	"testing"

	appstats "github.com/xtls/xray-core/app/stats"
	"github.com/xtls/xray-core/features/stats"
)

func TestSnapshotCounter(t *testing.T) {
	m := newManager(t)
	for _, manager := range []stats.Manager{nil, (*appstats.Manager)(nil), stats.NoopManager{}, m} {
		if d, ok := stats.SnapshotCounter(manager, "missing"); ok || d != (stats.CounterDescriptor{}) {
			t.Fatalf("missing counter: %+v, %t", d, ok)
		}
	}
	if m.GetCounter("missing") != nil {
		t.Fatal("snapshot registered a missing counter")
	}
	for name, want := range map[string]stats.CounterDescriptor{
		"user>>>name@example.test>>>traffic>>>uplink": {Scope: "user", Direction: "uplink"},
		"inbound>>>secret>>>traffic>>>downlink":       {Scope: "inbound", Direction: "downlink"},
		"outbound>>>private>>>traffic>>>uplink":       {Scope: "outbound", Direction: "uplink"},
		"user>>>secret>>>traffic>>>uplink>>>extra":    {},
		"private>>>secret>>>traffic>>>uplink":         {},
		"user>>>>>>traffic>>>uplink":                  {},
		"secret":                                      {},
	} {
		c, err := m.RegisterCounter(name)
		if err != nil {
			t.Fatal(err)
		}
		c.Set(17)
		want.Value = 17
		d, ok := stats.SnapshotCounter(m, name)
		if !ok || d != want || c.Value() != 17 {
			t.Errorf("snapshot %q = %+v, %t, want %+v and unchanged value", name, d, ok, want)
		}
	}
}

func TestSnapshotCounterConcurrentReplacement(t *testing.T) {
	const name = "user>>>private>>>traffic>>>uplink"
	m := newManager(t)
	var wg sync.WaitGroup
	start := make(chan struct{})
	wg.Go(func() {
		<-start
		for range 100 {
			c, err := m.GetOrRegisterCounter(name)
			if err != nil {
				t.Error(err)
				return
			}
			c.Add(1)
			if err := m.UnregisterCounter(name); err != nil {
				t.Error(err)
				return
			}
		}
	})
	for range 4 {
		wg.Go(func() {
			<-start
			for range 100 {
				d, ok := stats.SnapshotCounter(m, name)
				if ok && (d.Scope != "user" || d.Direction != "uplink" || d.Value < 0 || d.Value > 1) {
					t.Errorf("unexpected descriptor: %+v", d)
					return
				}
			}
		})
	}
	close(start)
	wg.Wait()
}
