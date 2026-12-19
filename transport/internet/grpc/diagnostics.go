package grpc

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Diagnostics counts stream setups and completions on both sides. Deadline
// expiry counts as a timeout, other abnormal completions as resets.
type Diagnostics struct {
	Enabled                                         bool
	Opened, SetupFailures, Timeouts, Closes, Resets uint64
}

type diagnosticCounters struct {
	opened, setupFailures, timeouts, closes, resets atomic.Uint64
}

var diagnostics atomic.Pointer[diagnosticCounters]

// SetDiagnosticsEnabled toggles process-wide counting for this transport.
// Counting is off by default. Disabling discards all counters.
func SetDiagnosticsEnabled(enabled bool) {
	if !enabled {
		diagnostics.Store(nil)
	} else if diagnostics.Load() == nil {
		diagnostics.CompareAndSwap(nil, new(diagnosticCounters))
	}
}

// DiagnosticsSnapshot returns a copy. Each counter is sampled independently.
func DiagnosticsSnapshot() Diagnostics {
	d := diagnostics.Load()
	if d == nil {
		return Diagnostics{}
	}
	return Diagnostics{
		Enabled:       true,
		Opened:        d.opened.Load(),
		SetupFailures: d.setupFailures.Load(),
		Timeouts:      d.timeouts.Load(),
		Closes:        d.closes.Load(),
		Resets:        d.resets.Load(),
	}
}

func recordSetup(err error) {
	diagnostics.Load().setup(err)
}

func (d *diagnosticCounters) setup(err error) {
	if d != nil {
		if err == nil {
			d.opened.Add(1)
		} else {
			d.setupFailures.Add(1)
			if isTimeout(err) {
				d.timeouts.Add(1)
			}
		}
	}
}

func isTimeout(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded
}

func (d *diagnosticCounters) outcome(err error) *atomic.Uint64 {
	switch {
	case err == nil:
		return &d.closes
	case isTimeout(err):
		return &d.timeouts
	default:
		return &d.resets
	}
}

// OnFinish may run before NewStream returns, even for a failed setup. Save
// only the selected counter until setup succeeds, never the error or peer.
func observeClient(ctx context.Context, cancel context.CancelFunc) (context.CancelFunc, []grpc.CallOption, func(error)) {
	d := diagnostics.Load()
	if d == nil {
		return cancel, nil, func(error) {}
	}
	var mu sync.Mutex
	var opened bool
	var outcome *atomic.Uint64
	finish := func(err error) {
		mu.Lock()
		defer mu.Unlock()
		if outcome == nil {
			outcome = d.outcome(err)
			if opened {
				outcome.Add(1)
			}
		}
	}
	setup := func(err error) {
		d.setup(err)
		if err != nil {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		opened = true
		if outcome != nil {
			outcome.Add(1)
		}
	}
	closeStream := func() { finish(ctx.Err()); cancel() }
	return closeStream, []grpc.CallOption{grpc.OnFinish(finish)}, setup
}
