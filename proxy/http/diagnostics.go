package http

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
)

// DiagnosticSnapshot counts parsed requests, upstream responses and CONNECT
// attempts. AuthSkipped means no credentials were required or offered.
// Session totals count handler returns, including a successfully written 407.
type DiagnosticSnapshot struct {
	AuthAccepted, AuthRejected, AuthSkipped        uint64
	HeadersAccepted, HeadersRejected               uint64
	SessionsCompleted, SessionsEOF, SessionsFailed uint64
}

type diagnosticKey struct{}
type diagnostics struct {
	mu     sync.Mutex
	counts DiagnosticSnapshot
}

// WithDiagnostics enables HTTP counters for the returned context and its
// children. The concurrent snapshot function returns a detached copy.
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

func (d *diagnostics) header(err error) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if err != nil {
		d.counts.HeadersRejected++
	} else {
		d.counts.HeadersAccepted++
	}
}

func (d *diagnostics) auth(required, accepted bool) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	switch {
	case !required:
		d.counts.AuthSkipped++
	case accepted:
		d.counts.AuthAccepted++
	default:
		d.counts.AuthRejected++
	}
}

func (d *diagnostics) tunnel(resp *http.Response, err error, offered bool) {
	if d == nil {
		return
	}
	d.header(err)
	if err != nil {
		return
	}
	switch resp.StatusCode {
	case http.StatusOK:
		d.auth(offered, true)
	case http.StatusProxyAuthRequired:
		d.auth(true, false)
	}
}

func (d *diagnostics) finish(err error) {
	if d == nil {
		return
	}
	eof := errors.Is(err, io.EOF)
	d.mu.Lock()
	defer d.mu.Unlock()
	switch {
	case err == nil:
		d.counts.SessionsCompleted++
	case eof:
		d.counts.SessionsEOF++
	default:
		d.counts.SessionsFailed++
	}
}
