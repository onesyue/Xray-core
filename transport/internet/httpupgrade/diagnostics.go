package httpupgrade

import (
	"errors"
	"net"
	"sync/atomic"
	"syscall"
)

// Diagnostics counts validated upgrades, failed setups, I/O timeouts,
// connection resets and explicit closes on both sides.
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
	if d := diagnostics.Load(); d != nil {
		if err == nil {
			d.opened.Add(1)
		} else {
			d.setupFailures.Add(1)
			recordError(err)
		}
	}
}

func recordError(err error) {
	if d := diagnostics.Load(); d != nil {
		var e net.Error
		switch {
		case errors.As(err, &e) && e.Timeout():
			d.timeouts.Add(1)
		case errors.Is(err, syscall.ECONNRESET), errors.Is(err, syscall.EPIPE):
			d.resets.Add(1)
		}
	}
}
