package shadowsocks_2022

import (
	"context"
	"sync/atomic"
)

type diagnosticsKey struct{}

// Diagnostics counts session events without retaining any session data.
type Diagnostics struct {
	sessions, errors, closes atomic.Uint64
}

// WithDiagnostics enables fresh counters for this context and its descendants.
func WithDiagnostics(ctx context.Context) (context.Context, *Diagnostics) {
	d := new(Diagnostics)
	return context.WithValue(ctx, diagnosticsKey{}, d), d
}

// Snapshot reads independently atomic totals. Each session ends once, including
// failed attempts. A session still in progress contributes only to sessions.
func (d *Diagnostics) Snapshot() (sessions, errors, closes uint64) {
	closes = d.closes.Load()
	errors = d.errors.Load()
	sessions = d.sessions.Load()
	return
}

func startSession(ctx context.Context) *Diagnostics {
	d, _ := ctx.Value(diagnosticsKey{}).(*Diagnostics)
	if d != nil {
		d.sessions.Add(1)
	}
	return d
}

func (d *Diagnostics) finish(failed bool) {
	if failed {
		d.errors.Add(1)
	}
	d.closes.Add(1)
}
