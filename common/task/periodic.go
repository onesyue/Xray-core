package task

import (
	"errors"
	"sync"
	"time"
)

var ErrInvalidInterval = errors.New("periodic interval must be positive")

// Periodic runs Execute immediately, then waits Interval after each success.
// Configure Interval and Execute before starting the task.
type Periodic struct {
	Interval time.Duration
	Execute  func() error

	access     sync.Mutex
	timer      *time.Timer
	running    bool
	generation uint64
}

func (t *Periodic) checkedExecute(generation uint64) error {
	t.access.Lock()
	if !t.running || t.generation != generation {
		t.access.Unlock()
		return nil
	}
	execute := t.Execute
	t.access.Unlock()

	err := execute()

	t.access.Lock()
	defer t.access.Unlock()
	// Close and a new Start can both run while Execute is in progress.
	if !t.running || t.generation != generation {
		return err
	}
	if err != nil {
		t.running = false
		t.timer = nil
		return err
	}
	if t.timer == nil {
		t.timer = time.AfterFunc(t.Interval, func() {
			t.checkedExecute(generation)
		})
	} else {
		t.timer.Reset(t.Interval)
	}
	return nil
}

// Start runs the first execution synchronously. Starting a running task is a no-op.
func (t *Periodic) Start() error {
	t.access.Lock()
	if t.running {
		t.access.Unlock()
		return nil
	}
	if t.Execute == nil {
		t.access.Unlock()
		return ErrNilCallback
	}
	if t.Interval <= 0 {
		t.access.Unlock()
		return ErrInvalidInterval
	}
	t.running = true
	t.generation++
	generation := t.generation
	t.access.Unlock()

	return t.checkedExecute(generation)
}

// Close stops scheduling without waiting for an in-flight Execute.
func (t *Periodic) Close() error {
	t.access.Lock()
	defer t.access.Unlock()

	t.running = false
	if t.timer != nil {
		t.timer.Stop()
		t.timer = nil
	}
	return nil
}
