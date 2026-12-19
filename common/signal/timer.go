package signal

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

type ActivityUpdater interface {
	Update()
}

type ActivityTimer struct {
	mu         sync.Mutex
	updated    atomic.Bool
	timer      *time.Timer
	generation uint64
	onTimeout  func()
}

func (t *ActivityTimer) Update() {
	t.updated.Store(true)
}

func (t *ActivityTimer) check(generation uint64, interval time.Duration) {
	t.mu.Lock()
	// Stop cannot recall a callback that has already started.
	if t.timer == nil || t.generation != generation {
		t.mu.Unlock()
		return
	}
	if t.updated.Swap(false) {
		t.timer.Reset(interval)
		t.mu.Unlock()
		return
	}
	cancel := t.stopLocked()
	t.mu.Unlock()
	cancel()
}

// stopLocked detaches the callback so it can run once, outside the lock.
func (t *ActivityTimer) stopLocked() func() {
	if t.timer != nil {
		t.timer.Stop()
		t.timer = nil
	}
	cancel := t.onTimeout
	t.onTimeout = nil
	return cancel
}

// Stop permanently disarms the timer without invoking its cancellation function.
// It returns false if the timer was already stopped or had expired.
func (t *ActivityTimer) Stop() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.stopLocked() != nil
}

func (t *ActivityTimer) SetTimeout(timeout time.Duration) {
	t.mu.Lock()
	if t.onTimeout == nil {
		t.mu.Unlock()
		return
	}
	if timeout == 0 {
		cancel := t.stopLocked()
		t.mu.Unlock()
		cancel()
		return
	}
	if t.timer != nil {
		t.timer.Stop()
	}
	t.generation++
	generation := t.generation
	t.updated.Store(false)
	t.timer = time.AfterFunc(timeout, func() { t.check(generation, timeout) })
	t.mu.Unlock()
}

// CancelAfterInactivity checks for activity once per interval. The callback may
// own resources independent of ctx, so only inactivity or SetTimeout(0) fires it.
func CancelAfterInactivity(ctx context.Context, cancel context.CancelFunc, timeout time.Duration) *ActivityTimer {
	timer := &ActivityTimer{onTimeout: cancel}
	timer.SetTimeout(timeout)
	return timer
}
