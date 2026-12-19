package task

import (
	"sync"
	"time"
)

// PeriodicSnapshot summarizes executions started and scheduling lag.
// Lag is the delay beyond Interval since the previous execution returned.
// The immediate execution on each Start has zero lag.
type PeriodicSnapshot struct {
	Runs    uint64
	LastLag time.Duration
	MaxLag  time.Duration
}

// PeriodicDiagnostics collects only runs started with StartWithDiagnostics.
// Its zero value is ready to use.
type PeriodicDiagnostics struct {
	mu     sync.Mutex
	totals PeriodicSnapshot
}

// Snapshot returns a consistent copy, even during Execute.
func (d *PeriodicDiagnostics) Snapshot() PeriodicSnapshot {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.totals
}

func (d *PeriodicDiagnostics) record(due time.Time) {
	var lag time.Duration
	if !due.IsZero() {
		lag = max(time.Since(due), 0)
	}

	d.mu.Lock()
	d.totals.Runs++
	d.totals.LastLag = lag
	d.totals.MaxLag = max(d.totals.MaxLag, lag)
	d.mu.Unlock()
}

// StartWithDiagnostics behaves like Start and records executions in d.
// An already running task keeps its current configuration.
func (t *Periodic) StartWithDiagnostics(d *PeriodicDiagnostics) error {
	if d == nil {
		return t.Start()
	}
	generation, execute, err := t.begin()
	if execute == nil {
		return err
	}
	d.record(time.Time{})
	return t.finish(generation, execute(), func() *time.Timer {
		// The deadline belongs only to this generation.
		interval := t.Interval
		due := time.Now().Add(interval)
		return time.AfterFunc(interval, func() {
			if tick := t.current(generation); tick != nil {
				d.record(due)
				err := tick()
				due = time.Now().Add(interval)
				t.finish(generation, err, nil)
			}
		})
	})
}
