package signal

import (
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestReplacedActivityCheck(t *testing.T) {
	var calls atomic.Int32
	timer := CancelAfterInactivity(t.Context(), func() { calls.Add(1) }, time.Hour)
	defer timer.SetTimeout(0)
	old := timer.generation
	timer.SetTimeout(2 * time.Hour)
	timer.check(old, time.Hour)
	if calls.Load() != 0 {
		t.Fatal("a stale check expired the replacement timer")
	}
}

func TestActivityTimerCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		var timer *ActivityTimer
		timer = CancelAfterInactivity(t.Context(), func() {
			calls.Add(1)
			timer.SetTimeout(0)
		}, time.Second)
		timer.Update()
		time.Sleep(time.Second)
		synctest.Wait()
		if calls.Load() != 0 {
			t.Fatal("activity did not extend the timer")
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if calls.Load() != 1 || timer.timer != nil || timer.onTimeout != nil || timer.Stop() {
			t.Fatal("expired timer retained resources or fired incorrectly")
		}
	})
}

func TestActivityTimerStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		timer := CancelAfterInactivity(t.Context(), func() { t.Error("stopped timer fired") }, time.Second)
		if !timer.Stop() || timer.Stop() {
			t.Fatal("Stop must disarm only once")
		}
		timer.SetTimeout(time.Second)
		timer.SetTimeout(0)
		time.Sleep(2 * time.Second)
	})
}

func TestConcurrentActivityTimerReset(t *testing.T) {
	var calls atomic.Int32
	timer := CancelAfterInactivity(t.Context(), func() { calls.Add(1) }, time.Hour)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for range 50 {
				timer.Update()
				timer.SetTimeout(time.Hour)
			}
			timer.SetTimeout(0)
		})
	}
	wg.Wait()
	if got := calls.Load(); got != 1 {
		t.Fatalf("callback called %d times", got)
	}
}
