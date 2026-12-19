package task

import (
	"sync"
	"time"
)

// Periodic is a task that runs periodically.
type Periodic struct {
	// Interval between executions. A non-positive interval runs Execute only once.
	Interval time.Duration
	// Execute is the task function
	Execute func() error

	access     sync.Mutex
	timer      *time.Timer
	generation uint64
	stats      PeriodicStats
}

// PeriodicStats counts calls started and errors returned across all starts.
type PeriodicStats struct {
	Running    bool
	Executions uint64
	Failures   uint64
}

// Snapshot returns a copy of the task's current state and lifetime counters.
func (t *Periodic) Snapshot() PeriodicStats {
	t.access.Lock()
	defer t.access.Unlock()
	return t.stats
}

func (t *Periodic) checkedExecute(generation uint64) error {
	t.access.Lock()
	if !t.stats.Running || generation != t.generation {
		t.access.Unlock()
		return nil
	}
	t.timer = nil
	t.stats.Executions++
	execute := t.Execute
	t.access.Unlock()

	err := execute()

	t.access.Lock()
	defer t.access.Unlock()
	if err != nil {
		t.stats.Failures++
	}
	// Close and Start may have replaced this run while Execute was in flight.
	if !t.stats.Running || generation != t.generation {
		return err
	}
	if err != nil || t.Interval <= 0 {
		t.stats.Running = false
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
	if t.stats.Running {
		t.access.Unlock()
		return nil
	}
	t.stats.Running = true
	t.generation++
	generation := t.generation
	t.access.Unlock()

	return t.checkedExecute(generation)
}

// Close implements common.Closable.
func (t *Periodic) Close() error {
	t.access.Lock()
	defer t.access.Unlock()

	t.stats.Running = false
	if t.timer != nil {
		t.timer.Stop()
		t.timer = nil
	}

	return nil
}
