package task

import (
	"sync"
	"time"
)

// Periodic is a task that runs periodically.
type Periodic struct {
	// Interval of the task being run
	Interval time.Duration
	// Execute is the task function
	Execute func() error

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
	t.access.Unlock()

	err := t.Execute()

	t.access.Lock()
	defer t.access.Unlock()
	// Close and a subsequent Start may have run while Execute was in flight.
	if !t.running || t.generation != generation {
		return err
	}
	if err != nil {
		t.running = false
		t.timer = nil
		return err
	}

	t.timer = time.AfterFunc(t.Interval, func() {
		t.checkedExecute(generation)
	})
	return nil
}

// Start implements common.Runnable.
func (t *Periodic) Start() error {
	t.access.Lock()
	if t.running {
		t.access.Unlock()
		return nil
	}
	t.running = true
	t.generation++
	generation := t.generation
	t.access.Unlock()
	return t.checkedExecute(generation)
}

// Close implements common.Closable.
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
