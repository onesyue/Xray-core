package freedom

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"

	"github.com/xtls/xray-core/transport/internet"
)

// Diagnostics counts completed dials and the resolution paths taken by Freedom.
// Literal, AsIs and Deferred cover attempts without an explicit preflight lookup.
// Resolved, Fallback and ForcedFailure cover strategy lookups, including UDP cache
// misses. SystemLookups counts explicit UDP system lookups, including fallbacks.
// Blocked counts connections sent to the blackhole, not individual blocked IPs.
// EOFs includes truncated reads. Error classes cover setup only, excluding relay traffic.
type Diagnostics struct {
	DialAttempts, DialFailures          uint64
	Literal, AsIs, Deferred             uint64
	Resolved, Fallback, ForcedFailure   uint64
	SystemLookups, SystemLookupFailures uint64
	Blocked, ProxyHeaderFailures        uint64
	EOFs, Timeouts, Canceled            uint64
}

var diagnostics struct {
	dialAttempts, dialFailures          atomic.Uint64
	literal, asIs, deferred             atomic.Uint64
	resolved, fallback, forcedFailure   atomic.Uint64
	systemLookups, systemLookupFailures atomic.Uint64
	blocked, proxyHeaderFailures        atomic.Uint64
	eofs, timeouts, canceled            atomic.Uint64
}

// SnapshotDiagnostics returns a detached, process-wide snapshot. Each field is
// monotonic and loaded independently, so concurrent events can span two reads.
func SnapshotDiagnostics() Diagnostics {
	return Diagnostics{
		DialAttempts:         diagnostics.dialAttempts.Load(),
		DialFailures:         diagnostics.dialFailures.Load(),
		Literal:              diagnostics.literal.Load(),
		AsIs:                 diagnostics.asIs.Load(),
		Deferred:             diagnostics.deferred.Load(),
		Resolved:             diagnostics.resolved.Load(),
		Fallback:             diagnostics.fallback.Load(),
		ForcedFailure:        diagnostics.forcedFailure.Load(),
		SystemLookups:        diagnostics.systemLookups.Load(),
		SystemLookupFailures: diagnostics.systemLookupFailures.Load(),
		Blocked:              diagnostics.blocked.Load(),
		ProxyHeaderFailures:  diagnostics.proxyHeaderFailures.Load(),
		EOFs:                 diagnostics.eofs.Load(),
		Timeouts:             diagnostics.timeouts.Load(),
		Canceled:             diagnostics.canceled.Load(),
	}
}

func recordDial(err error) {
	diagnostics.dialAttempts.Add(1)
	if err != nil {
		diagnostics.dialFailures.Add(1)
		recordSetupError(err)
	}
}

func recordLookup(strategy internet.DomainStrategy, err error) {
	if err == nil {
		diagnostics.resolved.Add(1)
		return
	}
	if strategy.ForceIP() {
		diagnostics.forcedFailure.Add(1)
	} else {
		diagnostics.fallback.Add(1)
	}
	recordSetupError(err)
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
