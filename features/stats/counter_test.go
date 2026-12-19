package stats_test

import (
	"context"
	"sync"
	"testing"

	appstats "github.com/xtls/xray-core/app/stats"
	"github.com/xtls/xray-core/features/stats"
)

func newManager(t *testing.T) stats.Manager {
	t.Helper()
	m, err := appstats.NewManager(context.Background(), &appstats.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.Close() })
	return m
}

func TestConcurrentCounterRegistration(t *testing.T) {
	m := newManager(t)
	const name = "inbound>>>test>>>traffic>>>uplink"
	const workers, increments = 16, 100
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			<-start
			c, err := m.GetOrRegisterCounter(name)
			if err != nil {
				t.Error(err)
				return
			}
			for range increments {
				c.Add(1)
			}
		})
	}
	close(start)
	wg.Wait()
	c := m.GetCounter(name)
	if c == nil || c.Value() != workers*increments {
		t.Fatal("concurrent registration lost counter updates")
	}
}
