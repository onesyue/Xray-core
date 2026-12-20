package stats_test

import (
	"context"
	"math"
	"sync"
	"testing"

	. "github.com/xtls/xray-core/app/stats"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/features/stats"
)

func TestStatsCounter(t *testing.T) {
	raw, err := common.CreateObject(context.Background(), &Config{})
	common.Must(err)

	m := raw.(stats.Manager)
	c, err := m.RegisterCounter("test.counter")
	common.Must(err)

	if v := c.Add(1); v != 1 {
		t.Fatal("unexpected Add(1) return: ", v, ", wanted ", 1)
	}

	if v := c.Set(0); v != 1 {
		t.Fatal("unexpected Set(0) return: ", v, ", wanted ", 1)
	}

	if v := c.Value(); v != 0 {
		t.Fatal("unexpected Value() return: ", v, ", wanted ", 0)
	}
}

func TestCounterLimits(t *testing.T) {
	for _, tc := range []struct {
		name               string
		start, delta, want int64
	}{
		{"overflow", math.MaxInt64 - 1, 2, math.MaxInt64},
		{"underflow", math.MinInt64 + 1, -2, math.MinInt64},
		{"largest delta", 1, math.MaxInt64, math.MaxInt64},
		{"smallest delta", -1, math.MinInt64, math.MinInt64},
		{"decrease from maximum", math.MaxInt64, math.MinInt64, -1},
		{"increase from minimum", math.MinInt64, math.MaxInt64, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var c Counter
			c.Set(tc.start)
			if got := c.Add(tc.delta); got != tc.want || c.Set(0) != tc.want {
				t.Fatalf("Add(%d) = %d, want %d stored and returned", tc.delta, got, tc.want)
			}
		})
	}
}

func TestCounterConcurrentAdd(t *testing.T) {
	var c Counter
	c.Set(math.MaxInt64 - 100)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				if c.Add(1) < 0 {
					t.Error("counter wrapped around")
					return
				}
			}
		})
	}
	wg.Wait()
	if c.Value() != math.MaxInt64 {
		t.Fatal("concurrent increments did not saturate")
	}
}

func TestCounterConcurrentReset(t *testing.T) {
	const workers, increments = 8, 1000
	var c Counter
	var totals [workers]int64
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			for j := range increments {
				c.Add(1)
				if j%17 == 0 {
					totals[i] += c.Set(0)
				}
			}
		})
	}
	wg.Wait()
	got := c.Set(0)
	for _, total := range totals {
		got += total
	}
	if got != workers*increments || c.Set(0) != 0 {
		t.Fatalf("resets accounted for %d of %d increments", got, workers*increments)
	}
}
