package burst

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestHealthPingRoundOwnership(t *testing.T) {
	h := NewHealthPing(t.Context(), nil, nil)
	defer h.StopScheduler()
	h.PutResult("live", time.Millisecond)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	h.cleanup(ctx, []string{"stale"})
	h.putResult(ctx, "stale", rttFailed)
	o := &Observer{hp: h}
	got := o.createResult()
	if len(got) != 1 || !got[0].Alive || got[0].HealthPing.All != 1 || got[0].Delay != 1 {
		t.Fatal("cancelled round changed current samples")
	}
	h.Cleanup(nil)
	if len(o.createResult()) != 0 {
		t.Fatal("current cleanup did not remove old samples")
	}
}

func TestHealthPingSchedulerLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := NewHealthPing(t.Context(), nil, nil)
		var calls atomic.Int32
		selector := func() ([]string, error) {
			calls.Add(1)
			return nil, nil
		}
		var starters sync.WaitGroup
		for range 4 {
			starters.Go(func() { h.StartScheduler(selector) })
		}
		starters.Wait()
		synctest.Wait()
		if calls.Load() != 2 {
			t.Fatal("expected just one initial and one scheduled check")
		}
		h.StopScheduler()
		h.StartScheduler(selector)
		synctest.Wait()
		if calls.Load() != 2 || h.ctx.Err() == nil {
			t.Fatal("stopped scheduler restarted")
		}
	})
}

func TestHealthPingBoundaries(t *testing.T) {
	for _, capacity := range []int{-1, 0, 1} {
		r := NewHealthPingResult(capacity, time.Hour)
		if r.GetWithCache().All != 0 {
			t.Fatal("empty cache reported a sample")
		}
		r.Put(time.Second)
		if r.GetWithCache().All != max(0, capacity) {
			t.Fatal("unexpected sample count")
		}
		r.Put(rttFailed)
		if r.GetWithCache().Fail != max(0, capacity) {
			t.Fatal("cache retained an overwritten sample")
		}
	}
	if samplingPeriod(math.MaxInt64, 2) != math.MaxInt64 || samplingPeriod(time.Second, 3) != 3*time.Second {
		t.Fatal("incorrect sampling period")
	}
	h := NewHealthPing(t.Context(), nil, nil)
	h.doCheck(t.Context(), []string{"a", "b"}, 0, math.MaxInt)
	h.StopScheduler()
	if h.ctx.Err() == nil {
		t.Fatal("stop before start did not cancel manual probes")
	}
}
