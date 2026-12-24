package task

import (
	"runtime"
	"sync"

	"golang.org/x/sync/errgroup"
)

// ParallelForN runs fn(0..n-1) in parallel across runtime.GOMAXPROCS(0) worker
// goroutines. Indices are partitioned into contiguous chunks so the number of
// spawned goroutines stays bounded regardless of n.
//
// fn must be safe to call concurrently from different goroutines (each call
// receives its own unique index). Output collected by writing to indexed slots
// in a pre-allocated slice is a common safe pattern.
//
// A worker stops at its first error. ParallelForN waits for all workers and
// returns the first non-nil error reported by fn.
func ParallelForN(n int, fn func(i int) error) error {
	if n <= 0 {
		return nil
	}
	if fn == nil {
		return ErrNilCallback
	}
	workers := min(runtime.GOMAXPROCS(0), n)
	// Round up and cap the last chunk without overflowing at MaxInt.
	chunk := 1 + (n-1)/workers
	var eg errgroup.Group
	for next := 0; next < n; {
		start := next
		end := start + min(chunk, n-start)
		next = end
		eg.Go(func() error {
			for i := start; i < end; i++ {
				if err := fn(i); err != nil {
					return err
				}
			}
			return nil
		})
	}
	return eg.Wait()
}

// ParallelDiagnostics tracks calls made through its ParallelForN method.
// Its zero value is ready for use, including by concurrent callers.
type ParallelDiagnostics struct {
	mu    sync.Mutex
	state ParallelState
}

// ParallelState counts callbacks in progress and those that have returned.
// Failed is the subset of Completed that returned a non-nil error.
type ParallelState struct {
	Active    int
	Completed uint64
	Failed    uint64
}

// Snapshot returns a consistent copy without waiting for callbacks to finish.
func (d *ParallelDiagnostics) Snapshot() ParallelState {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.state
}

// ParallelForN runs ParallelForN with per-callback accounting.
func (d *ParallelDiagnostics) ParallelForN(n int, fn func(int) error) error {
	if fn == nil {
		return ParallelForN(n, nil)
	}
	return ParallelForN(n, func(i int) error {
		d.mu.Lock()
		d.state.Active++
		d.mu.Unlock()

		err := fn(i)

		d.mu.Lock()
		d.state.Active--
		d.state.Completed++
		if err != nil {
			d.state.Failed++
		}
		d.mu.Unlock()
		return err
	})
}
