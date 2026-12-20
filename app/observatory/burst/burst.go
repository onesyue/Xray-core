package burst

import (
	"context"
	"math"
	"sync"
	"time"
)

const (
	rttFailed = time.Duration(math.MaxInt64 - iota)
	rttUntested
	rttUnqualified
)

// DiagnosticSnapshot counts manual, initial and scheduled rounds. Ping outcomes
// are disjoint. CanceledPings includes pending timers in a canceled round.
type DiagnosticSnapshot struct {
	Rounds, EmptyRounds, SelectionFailures, CanceledRounds uint64
	PingSuccesses, PingFailures, PingTimeouts              uint64
	ConnectivityFailures, CanceledPings                    uint64
	ResultEvictions, SampleOverwrites                      uint64
}

type diagnosticsKey struct{}

type diagnostics struct {
	mu       sync.Mutex
	snapshot DiagnosticSnapshot
}

// WithDiagnostics enables cumulative, identifier-free counts for observers and
// health checkers created with the returned context. Each call starts at zero.
func WithDiagnostics(ctx context.Context) (context.Context, func() DiagnosticSnapshot) {
	d := new(diagnostics)
	return context.WithValue(ctx, diagnosticsKey{}, d), func() DiagnosticSnapshot {
		d.mu.Lock()
		defer d.mu.Unlock()
		return d.snapshot
	}
}

func (d *diagnostics) record(update func(*DiagnosticSnapshot)) {
	if d == nil {
		return
	}
	d.mu.Lock()
	update(&d.snapshot)
	d.mu.Unlock()
}
