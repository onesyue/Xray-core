package burst

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/features/outbound"
)

type burstSelector struct {
	outbound.Manager
	selectTags func() []string
}

func (s burstSelector) Select([]string) []string { return s.selectTags() }

func TestObserverConcurrentStartClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, snapshot := WithDiagnostics(t.Context())
		var calls atomic.Int32
		o := &Observer{
			config: &Config{SubjectSelector: []string{"sample"}},
			hp:     NewHealthPing(ctx, nil, nil),
			ohm: burstSelector{selectTags: func() []string {
				calls.Add(1)
				return nil
			}},
		}
		var wg sync.WaitGroup
		for range 16 {
			wg.Go(func() {
				if err := o.Start(); err != nil {
					t.Error(err)
				}
				o.Check(nil)
				_, _ = o.GetObservation(ctx)
				_ = snapshot()
			})
			wg.Go(func() {
				if err := o.Close(); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		synctest.Wait()
		before := snapshot()
		if calls.Load() > 2 || o.hp.ctx.Err() == nil {
			t.Fatal("multiple schedulers or uncanceled observer")
		}
		if err := o.Start(); err != nil {
			t.Fatal(err)
		}
		o.Check(nil)
		time.Sleep(time.Hour)
		if snapshot() != before {
			t.Fatal("closed observer restarted")
		}
		if msg, err := o.GetObservation(o.hp.ctx); err != context.Canceled || msg != nil {
			t.Fatal("canceled observation returned a result")
		}
	})
}

func TestObserverRejectsStaleSelections(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, snapshot := WithDiagnostics(t.Context())
		h := NewHealthPing(ctx, nil, &HealthPingConfig{
			Interval: int64(10 * time.Second), SamplingCount: 1, Destination: "bad%url",
		})
		h.PutResult("old", time.Millisecond)
		release := make(chan struct{})
		var calls atomic.Int32
		o := &Observer{
			config: &Config{SubjectSelector: []string{"sample"}},
			hp:     h,
			ohm: burstSelector{selectTags: func() []string {
				if calls.Add(1) <= 2 {
					<-release
					return []string{"stale"}
				}
				return nil
			}},
		}
		if err := o.Start(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		time.Sleep(10 * time.Second)
		synctest.Wait()
		h.PutResult("current", time.Millisecond)
		close(release)
		synctest.Wait()
		if err := o.Close(); err != nil {
			t.Fatal(err)
		}
		h.PutResult("late", time.Millisecond)
		h.Cleanup(nil)
		if got := o.createResult(); len(got) != 1 || got[0].OutboundTag != "current" {
			t.Fatal("late results changed the current selection")
		}
		want := DiagnosticSnapshot{Rounds: 3, CanceledRounds: 2, EmptyRounds: 1, ResultEvictions: 1}
		if got := snapshot(); got != want {
			t.Fatalf("selections = %+v, want %+v", got, want)
		}
	})
}
