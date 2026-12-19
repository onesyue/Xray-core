package kcp

import (
	"errors"
	"net"
	"sync/atomic"
)

// Diagnostics counts sessions, failed dials, data retransmissions, I/O
// and idle timeouts, local closes and peer or forced termination.
type Diagnostics struct {
	Enabled                                                      bool
	Opened, SetupFailures, Retransmits, Timeouts, Closes, Resets uint64
}

type diagnosticCounters struct {
	opened, setupFailures, retransmits, timeouts, closes, resets atomic.Uint64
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
		Retransmits:   d.retransmits.Load(),
		Timeouts:      d.timeouts.Load(),
		Closes:        d.closes.Load(),
		Resets:        d.resets.Load(),
	}
}

func recordDialFailure(err error) {
	if d := diagnostics.Load(); d != nil {
		d.setupFailures.Add(1)
		var e net.Error
		if errors.As(err, &e) && e.Timeout() {
			d.timeouts.Add(1)
		}
	}
}

func recordTimeout() {
	if d := diagnostics.Load(); d != nil {
		d.timeouts.Add(1)
	}
}
