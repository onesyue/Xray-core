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
	updated   atomic.Bool
	mu        sync.Mutex
	timer     *time.Timer
	timeout   time.Duration
	onTimeout func()
	finished  bool
}

// Update coalesces activity without waiting for a timer or callback.
func (t *ActivityTimer) Update() {
	t.updated.Store(true)
}

// finishLocked commits the terminal state and releases mu before invoking
// the callback, which may itself call SetTimeout.
func (t *ActivityTimer) finishLocked() {
	t.finished = true
	t.timer = nil
	cancel := t.onTimeout
	t.onTimeout = nil
	t.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// SetTimeout starts a fresh inactivity window. A non-positive timeout
// finishes the timer immediately and at most once.
func (t *ActivityTimer) SetTimeout(timeout time.Duration) {
	t.mu.Lock()
	if t.finished {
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
	var timer *time.Timer
	timer = time.AfterFunc(timeout, func() {
		t.mu.Lock()
		// Stop cannot recall a callback already waiting for the lock.
		if t.timer != timer {
			t.mu.Unlock()
			return
		}
		if t.updated.Swap(false) {
			timer.Reset(t.timeout)
			t.mu.Unlock()
			return
		}
		t.finishLocked()
	})
	t.timer = timer
	t.mu.Unlock()
}

// CancelAfterInactivity invokes cancel after a window without updates.
// The callback may own cleanup beyond canceling ctx, so it must still run
// when ctx is independently canceled.
func CancelAfterInactivity(ctx context.Context, cancel context.CancelFunc, timeout time.Duration) *ActivityTimer {
	timer := &ActivityTimer{onTimeout: cancel}
	timer.SetTimeout(timeout)
	return timer
}

// ActivitySnapshot describes the current inactivity window. A finished timer
// with a non-positive Timeout was stopped explicitly. A positive Timeout means
// it expired without activity. Finished does not wait for the callback to return.
type ActivitySnapshot struct {
	Timeout       time.Duration
	UpdatePending bool
	Finished      bool
}

// Snapshot reads existing state without consuming an update or resetting the timer.
func (t *ActivityTimer) Snapshot() ActivitySnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	return ActivitySnapshot{
		Timeout:       t.timeout,
		UpdatePending: !t.finished && t.updated.Load(),
		Finished:      t.finished,
	}
}
