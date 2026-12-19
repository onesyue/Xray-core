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
	timer      *time.Timer
	generation uint64
	timeout    time.Duration
	updated    atomic.Bool
	onTimeout  context.CancelFunc
}

// ActivityTimerStats describes the current check interval and pending activity.
type ActivityTimerStats struct {
	Timeout time.Duration
	Active  bool
	Updated bool
}

// Snapshot observes pending activity without consuming it.
func (t *ActivityTimer) Snapshot() ActivityTimerStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	return ActivityTimerStats{
		Timeout: t.timeout,
		Active:  t.timer != nil,
		Updated: t.timer != nil && t.updated.Load(),
	}
}

func (t *ActivityTimer) Update() {
	t.updated.Store(true)
}

func (t *ActivityTimer) check(generation uint64) {
	t.mu.Lock()
	// Stop cannot withdraw a callback that has already started.
	if generation != t.generation || t.timer == nil {
		t.mu.Unlock()
		return
	}
	if t.updated.Swap(false) {
		t.timer.Reset(t.timeout)
		t.mu.Unlock()
		return
	}
	t.finishLocked()
}

// finishLocked releases mu before invoking the callback, which may reenter SetTimeout.
func (t *ActivityTimer) finishLocked() {
	cancel := t.onTimeout
	t.onTimeout = nil
	t.timer = nil
	t.mu.Unlock()
	cancel()
}

// SetTimeout starts a fresh check interval. Non-positive timeouts expire immediately.
func (t *ActivityTimer) SetTimeout(timeout time.Duration) {
	t.mu.Lock()
	if t.onTimeout == nil {
		t.mu.Unlock()
		return
	}
	if t.timer != nil {
		t.timer.Stop()
	}
	t.timeout = timeout
	if timeout <= 0 {
		t.finishLocked()
		return
	}

	t.updated.Store(false)
	t.generation++
	generation := t.generation
	t.timer = time.AfterFunc(timeout, func() { t.check(generation) })
	t.mu.Unlock()
}

// CancelAfterInactivity checks for activity once per interval. The callback may
// cancel work independent of ctx, so ctx cancellation does not end the checks.
func CancelAfterInactivity(ctx context.Context, cancel context.CancelFunc, timeout time.Duration) *ActivityTimer {
	timer := &ActivityTimer{onTimeout: cancel}
	timer.SetTimeout(timeout)
	return timer
}
