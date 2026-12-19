package signal_test

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	. "github.com/xtls/xray-core/common/signal"
)

func TestActivityTimerConcurrentFinish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		var timer *ActivityTimer
		timer = CancelAfterInactivity(t.Context(), func() {
			calls.Add(1)
			timer.SetTimeout(0)
		}, time.Hour)
		var wg sync.WaitGroup
		for range 32 {
			wg.Go(func() {
				timer.Update()
				timer.SetTimeout(time.Second)
				timer.SetTimeout(-time.Second)
			})
		}
		wg.Wait()
		if got := calls.Load(); got != 1 {
			t.Fatalf("expected one immediate cancellation, got %d", got)
		}
		timer.SetTimeout(time.Second)
		time.Sleep(2 * time.Hour)
		if calls.Load() != 1 {
			t.Fatal("finished timer restarted")
		}
	})
}

func TestActivityTimerWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		CancelAfterInactivity(nil, nil, 0)
		CancelAfterInactivity(nil, nil, time.Second)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		timer := CancelAfterInactivity(ctx, cancel, time.Second)
		timer.SetTimeout(2 * time.Second)
		timer.Update()
		time.Sleep(3 * time.Second)
		if ctx.Err() != nil {
			t.Fatal("replaced timer fired or update was lost")
		}
		time.Sleep(2 * time.Second)
		if ctx.Err() != context.Canceled {
			t.Fatal("idle timer did not cancel")
		}
	})
}

func TestActivityTimer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	timer := CancelAfterInactivity(ctx, cancel, time.Second*4)
	time.Sleep(time.Second * 6)
	if ctx.Err() == nil {
		t.Error("expected some error, but got nil")
	}
	runtime.KeepAlive(timer)
}

func TestActivityTimerUpdate(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	timer := CancelAfterInactivity(ctx, cancel, time.Second*10)
	time.Sleep(time.Second * 3)
	if ctx.Err() != nil {
		t.Error("expected nil, but got ", ctx.Err().Error())
	}
	timer.SetTimeout(time.Second * 1)
	time.Sleep(time.Second * 2)
	if ctx.Err() == nil {
		t.Error("expected some error, but got nil")
	}
	runtime.KeepAlive(timer)
}

func TestActivityTimerNonBlocking(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	timer := CancelAfterInactivity(ctx, cancel, 0)
	time.Sleep(time.Second * 1)
	select {
	case <-ctx.Done():
	default:
		t.Error("context not done")
	}
	timer.SetTimeout(0)
	timer.SetTimeout(1)
	timer.SetTimeout(2)
}

func TestActivityTimerZeroTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	timer := CancelAfterInactivity(ctx, cancel, 0)
	select {
	case <-ctx.Done():
	default:
		t.Error("context not done")
	}
	runtime.KeepAlive(timer)
}
