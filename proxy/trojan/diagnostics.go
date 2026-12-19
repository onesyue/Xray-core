package trojan

import (
	"context"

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
