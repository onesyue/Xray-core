package task_test

import (
	"errors"
	"math"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/task"
)

func TestPeriodicInvalidStart(t *testing.T) {
	p := &task.Periodic{Interval: time.Second}
	if err := p.Start(); err != task.ErrNilCallback {
		t.Fatalf("nil callback: %v", err)
	}
	p.Execute = func() error { t.Fatal("invalid task ran"); return nil }
	for _, interval := range []time.Duration{0, -time.Second} {
		p.Interval = interval
		if err := p.Start(); err != task.ErrInvalidInterval {
			t.Fatalf("interval %v: %v", interval, err)
		}
	}
	if got := p.Snapshot(); got != (task.PeriodicState{}) {
		t.Fatalf("failed starts changed state: %+v", got)
	}
}

func TestPeriodicSnapshotAcrossRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, oldErr := range []error{nil, errors.New("old run failed")} {
			release := make(chan struct{})
			p := &task.Periodic{Interval: time.Hour, Execute: func() error {
				<-release
				return oldErr
			}}
			first := make(chan error, 1)
			go func() { first <- p.Start() }()
			synctest.Wait()
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() { p.Close() })
			}
			wg.Wait()
			want := task.PeriodicState{Starts: 1, Runs: 1, Active: 1}
			if got := p.Snapshot(); got != want {
				t.Fatalf("closed during callback: %+v", got)
			}

			p.Interval = time.Second
			p.Execute = func() error {
				if p.Snapshot().Runs == 3 {
					return errors.New("stop on first tick")
				}
				return nil
			}
			for range 8 {
				wg.Go(func() {
					if err := p.Start(); err != nil {
						t.Errorf("restart: %v", err)
					}
				})
			}
			wg.Wait()
			time.Sleep(time.Second / 2)
			close(release)
			if err := <-first; err != oldErr {
				t.Fatalf("old run returned %v, want %v", err, oldErr)
			}
			want = task.PeriodicState{Starts: 2, Runs: 2, Running: true}
			if got := p.Snapshot(); got != want {
				t.Fatalf("after old run returned: %+v", got)
			}
			// A stale completion must neither stop nor postpone the new tick.
			time.Sleep(750 * time.Millisecond)
			want = task.PeriodicState{Starts: 2, Runs: 3}
			if got := p.Snapshot(); got != want {
				t.Fatalf("after tick error: %+v", got)
			}
		}
	})
}

func TestParallelBoundaries(t *testing.T) {
	var d task.ParallelDiagnostics
	if err := d.ParallelForN(-1, nil); err != nil {
		t.Fatal(err)
	}
	if err := d.ParallelForN(1, nil); err != task.ErrNilCallback {
		t.Fatalf("nil callback: %v", err)
	}
	stop := errors.New("stop each worker immediately")
	if err := task.ParallelForN(math.MaxInt, func(int) error { return stop }); err != stop {
		t.Fatalf("MaxInt: %v", err)
	}
}

func TestParallelSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var d task.ParallelDiagnostics
		release := make(chan struct{})
		failure := errors.New("callback failed")
		var wg sync.WaitGroup
		for _, result := range []error{nil, failure} {
			wg.Go(func() {
				err := d.ParallelForN(1, func(int) error {
					<-release
					return result
				})
				if err != result {
					t.Errorf("got %v, want %v", err, result)
				}
			})
		}
		synctest.Wait()
		if got := d.Snapshot(); got != (task.ParallelState{Active: 2}) {
			t.Fatalf("during callbacks: %+v", got)
		}
		close(release)
		wg.Wait()
		if err := d.ParallelForN(100, func(int) error { return nil }); err != nil {
			t.Fatal(err)
		}
		if got := d.Snapshot(); got != (task.ParallelState{Completed: 102, Failed: 1}) {
			t.Fatalf("after callbacks: %+v", got)
		}
	})
}
