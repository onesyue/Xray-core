package shadowsocks_2022

import (
	"context"
	"errors"
	"io"

	"github.com/xtls/xray-core/proxy/shadowsocks/diagnostics"
)

type diagnosticKey struct{}

// WithDiagnostics enables counters for this protocol's Process calls in ctx
// and its descendants. The returned function reads an independent snapshot.
func WithDiagnostics(ctx context.Context) (context.Context, func() diagnostics.Snapshot) {
	d := new(diagnostics.Counters)
	return context.WithValue(ctx, diagnosticKey{}, d), d.Snapshot
}

func diagnosticsFromContext(ctx context.Context) *diagnostics.Counters {
	d, _ := ctx.Value(diagnosticKey{}).(*diagnostics.Counters)
	return d
}

// Preserve the original cause and text. Classification never parses error text.
type aeadError struct{ error }

func (e aeadError) Unwrap() error { return e.error }

func recordDecodeError(d *diagnostics.Counters, err error) {
	if d == nil || err == nil {
		return
	}
	var openErr aeadError
	switch {
	case errors.Is(err, ErrSaltNotUnique), errors.Is(err, ErrPacketIdNotUnique):
		d.Record(diagnostics.ReplayError)
	case errors.Is(err, ErrBadKey), errors.Is(err, ErrBadTimestamp), errors.Is(err, errRequestSalt), errors.Is(err, errSessionMismatch):
		d.Record(diagnostics.AuthRejected)
	case errors.As(err, &openErr):
		d.Record(diagnostics.AEADError)
	default:
		d.Record(diagnostics.DecodeError)
	}
}

func recordStreamError(d *diagnostics.Counters, err error) {
	if d == nil || err == nil {
		return
	}
	var openErr aeadError
	if errors.As(err, &openErr) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, ErrInvalidRequest) {
		recordDecodeError(d, err)
	}
}
