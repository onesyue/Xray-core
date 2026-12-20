package signal_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/signal"
)

func TestNotifierSnapshot(t *testing.T) {
	n := signal.NewNotifier()
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			n.Signal()
			if got := n.Snapshot().Pending; got != 1 {
				t.Errorf("pending = %d, want 1", got)
			}
		})
	}
	wg.Wait()
	select {
	case <-n.Wait():
	default:
		t.Fatal("snapshot consumed the notification")
	}
	if got := n.Snapshot().Pending; got != 0 {
		t.Fatalf("pending after receive = %d", got)
	}
}

func TestActivitySnapshotAfterContextCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		var calls atomic.Int32
		timer := signal.CancelAfterInactivity(ctx, func() {
			calls.Add(1)
			cancel()
		}, time.Second)
		// The timeout callback can own cleanup independent of ctx.
		cancel()
		timer.SetTimeout(2 * time.Second)
		timer.Update()
		want := signal.ActivitySnapshot{Timeout: 2 * time.Second, UpdatePending: true}
		if got := timer.Snapshot(); got != want {
			t.Fatalf("after update = %+v", got)
		}
		time.Sleep(3 * time.Second)
		want.UpdatePending = false
		if got := timer.Snapshot(); got != want || calls.Load() != 0 {
			t.Fatalf("after first window = %+v, calls = %d", got, calls.Load())
		}
		time.Sleep(2 * time.Second)
		want.Finished = true
		if got := timer.Snapshot(); got != want || calls.Load() != 1 {
			t.Fatalf("after idle window = %+v, calls = %d", got, calls.Load())
		}
	})
}

func TestActivityConcurrentStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var timer *signal.ActivityTimer
		var calls atomic.Int32
		timer = signal.CancelAfterInactivity(ctx, func() {
			calls.Add(1)
			cancel()
			if got := timer.Snapshot(); !got.Finished || got.UpdatePending || got.Timeout > 0 {
				t.Errorf("during callback = %+v", got)
			}
			timer.SetTimeout(0) // Reentrant cleanup must not deadlock.
		}, time.Hour)
		var wg sync.WaitGroup
		wg.Go(cancel)
		for range 16 {
			wg.Go(func() {
				timer.Update()
				timer.SetTimeout(time.Minute)
				timer.SetTimeout(-time.Second)
			})
		}
		wg.Wait()
		if calls.Load() != 1 {
			t.Fatal("negative timeout did not finish exactly once")
		}
		timer.SetTimeout(time.Second)
		time.Sleep(2 * time.Hour)
		if !timer.Snapshot().Finished || calls.Load() != 1 {
			t.Fatal("finished timer restarted")
		}
	})
}
