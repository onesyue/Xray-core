package dokodemo

import (
	"context"
	"errors"
	"io"
	"sync"
)

// DiagnosticSnapshot counts destination validation and handler returns.
// Dokodemo performs no proxy authentication. Packet totals refer only to
// redirected UDP frames handled by PacketWriter.
type DiagnosticSnapshot struct {
	AuthSkipped                                    uint64
	DestinationsAccepted, DestinationsRejected     uint64
	PacketsWritten, PacketsDropped                 uint64
	SessionsCompleted, SessionsEOF, SessionsFailed uint64
}

type diagnosticKey struct{}
type diagnostics struct {
	mu     sync.Mutex
	counts DiagnosticSnapshot
}

// WithDiagnostics enables Dokodemo counters for the returned context and
// its children. Concurrent callers can read independent snapshot copies.
func WithDiagnostics(ctx context.Context) (context.Context, func() DiagnosticSnapshot) {
	d := new(diagnostics)
	return context.WithValue(ctx, diagnosticKey{}, d), func() DiagnosticSnapshot {
		d.mu.Lock()
		defer d.mu.Unlock()
		return d.counts
	}
}

func diagnosticsFrom(ctx context.Context) *diagnostics {
	d, _ := ctx.Value(diagnosticKey{}).(*diagnostics)
	return d
}

func (d *diagnostics) finish(valid bool, err error) {
	if d == nil {
		return
	}
	eof := errors.Is(err, io.EOF)
	d.mu.Lock()
	defer d.mu.Unlock()
	d.counts.AuthSkipped++
	if valid {
		d.counts.DestinationsAccepted++
	} else {
		d.counts.DestinationsRejected++
	}
	switch {
	case err == nil:
		d.counts.SessionsCompleted++
	case eof:
		d.counts.SessionsEOF++
	default:
		d.counts.SessionsFailed++
	}
}

func (d *diagnostics) packets(written bool, n int) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if written {
		d.counts.PacketsWritten += uint64(n)
	} else {
		d.counts.PacketsDropped += uint64(n)
	}
}
