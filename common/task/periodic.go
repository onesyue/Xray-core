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

// A stopped timer may already be firing. Validate its generation before
// reading configuration that can be replaced after Close.
func (t *Periodic) current(generation uint64) func() error {
	t.access.Lock()
	defer t.access.Unlock()
	if !t.running || t.generation != generation {
		return nil
	}
	return t.Execute
}

// Only the synchronous execution supplies newTimer. Later ticks reuse it.
func (t *Periodic) finish(generation uint64, err error, newTimer func() *time.Timer) error {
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
	if newTimer != nil {
		t.timer = newTimer()
	} else {
		t.timer.Reset(t.Interval)
	}
	return nil
}

// Start runs the first execution synchronously. Starting a running task is a no-op.
func (t *Periodic) Start() error {
	generation, execute, err := t.begin()
	if execute == nil {
		return err
	}
	return t.finish(generation, execute(), func() *time.Timer {
		return time.AfterFunc(t.Interval, func() {
			if tick := t.current(generation); tick != nil {
				t.finish(generation, tick(), nil)
			}
		})
	})
}

func (t *Periodic) begin() (generation uint64, execute func() error, err error) {
	t.access.Lock()
	defer t.access.Unlock()
	if t.running {
		return 0, nil, nil
	}
	if t.Execute == nil {
		return 0, nil, ErrNilCallback
	}
	if t.Interval <= 0 {
		return 0, nil, ErrInvalidInterval
	}
	t.running = true
	t.generation++
	return t.generation, t.Execute, nil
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
