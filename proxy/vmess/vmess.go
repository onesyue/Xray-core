// Package vmess contains the implementation of VMess protocol and transportation.
//
// VMess contains both inbound and outbound connections. VMess inbound is usually used on servers
// together with 'freedom' to talk to final destination, while VMess outbound is usually used on
// clients with 'socks' for proxying.
package vmess

import (
	"context"

	"github.com/xtls/xray-core/proxy/vmess/internal/diagnostics"
)

// DiagnosticSnapshot is a detached copy of the VMess outcome totals.
type DiagnosticSnapshot = diagnostics.Snapshot

// WithDiagnostics enables VMess counters only for handlers using the returned
// context or its children. The snapshot function is safe for concurrent use.
func WithDiagnostics(ctx context.Context) (context.Context, func() DiagnosticSnapshot) {
	return diagnostics.WithCounters(ctx)
}
