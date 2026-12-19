package socks

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
)

// Diagnostics counts completed dials and SOCKS handshakes in either direction.
// MethodRejects covers incompatible auth methods, AuthRejects invalid credentials.
// ProtocolRejects covers unsupported versions, commands and refused requests.
// EOFs includes truncated reads. Error classes cover setup only, excluding relay traffic.
type Diagnostics struct {
	DialAttempts, DialFailures                  uint64
	Handshakes, HandshakeFailures               uint64
	MethodRejects, AuthRejects, ProtocolRejects uint64
	EOFs, Timeouts, Canceled                    uint64
}

var diagnostics struct {
	dialAttempts, dialFailures                  atomic.Uint64
	handshakes, handshakeFailures               atomic.Uint64
	methodRejects, authRejects, protocolRejects atomic.Uint64
	eofs, timeouts, canceled                    atomic.Uint64
}

// SnapshotDiagnostics returns a detached, process-wide snapshot. Each field is
// monotonic and loaded independently, so concurrent events can span two reads.
func SnapshotDiagnostics() Diagnostics {
	return Diagnostics{
		DialAttempts:      diagnostics.dialAttempts.Load(),
		DialFailures:      diagnostics.dialFailures.Load(),
		Handshakes:        diagnostics.handshakes.Load(),
		HandshakeFailures: diagnostics.handshakeFailures.Load(),
		MethodRejects:     diagnostics.methodRejects.Load(),
		AuthRejects:       diagnostics.authRejects.Load(),
		ProtocolRejects:   diagnostics.protocolRejects.Load(),
		EOFs:              diagnostics.eofs.Load(),
		Timeouts:          diagnostics.timeouts.Load(),
		Canceled:          diagnostics.canceled.Load(),
	}
}

func recordDial(err error) {
	diagnostics.dialAttempts.Add(1)
	if err != nil {
		diagnostics.dialFailures.Add(1)
		recordSetupError(err)
	}
}

func recordHandshake(err error) {
	diagnostics.handshakes.Add(1)
	if err != nil {
		diagnostics.handshakeFailures.Add(1)
		recordSetupError(err)
	}
}

func recordSetupError(err error) {
	var networkError net.Error
	switch {
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		diagnostics.eofs.Add(1)
	case errors.Is(err, context.Canceled):
		diagnostics.canceled.Add(1)
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &networkError) && networkError.Timeout():
		diagnostics.timeouts.Add(1)
	}
}
