package task

import (
	"errors"
	"sync"
	"time"
)

var (
	ErrInvalidInterval = errors.New("periodic interval must be positive")
	ErrNilCallback     = errors.New("nil task callback")
)

// Periodic runs Execute immediately, then waits Interval after each success.
// Configure Interval and Execute before starting the task.
type Periodic struct {
	Interval time.Duration
	Execute  func() error

	access sync.Mutex
	timer  *time.Timer
	state  PeriodicState
}

// PeriodicState counts starts and calls to Execute across restarts.
// Running reports whether scheduling is enabled. Active counts calls still
// in progress, including those from a previous start that outlived Close.
type PeriodicState struct {
	Starts  uint64
	Runs    uint64
	Active  int
	Running bool
}

// Snapshot returns a copy of the task state, even during Execute.
func (t *Periodic) Snapshot() PeriodicState {
	t.access.Lock()
	defer t.access.Unlock()
	return t.state
}

func (t *Periodic) checkedExecute(generation uint64) error {
	t.access.Lock()
	if !t.state.Running || t.state.Starts != generation {
		t.access.Unlock()
		return nil
	}
	execute := t.Execute
	t.state.Runs++
	t.state.Active++
	t.access.Unlock()

	err := execute()

	t.access.Lock()
	defer t.access.Unlock()
	t.state.Active--
	// Close and a new Start can both run while Execute is in progress.
	if !t.state.Running || t.state.Starts != generation {
		return err
	}
	if err == nil && t.Interval <= 0 {
		err = ErrInvalidInterval
	}
	if err != nil {
		t.state.Running = false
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
	if t.state.Running {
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
	t.state.Running = true
	t.state.Starts++
	generation := t.state.Starts
	t.access.Unlock()

	return t.checkedExecute(generation)
}

// Close stops scheduling without waiting for an in-flight Execute.
func (t *Periodic) Close() error {
	t.access.Lock()
	defer t.access.Unlock()

	t.state.Running = false
	if t.timer != nil {
		t.timer.Stop()
		t.timer = nil
	}
	return nil
}
