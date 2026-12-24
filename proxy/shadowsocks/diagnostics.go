package shadowsocks

import (
	"context"
	"crypto/cipher"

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

// observedAEAD counts only failed opens on the authenticated stream.
type observedAEAD struct {
	cipher.AEAD
	d *diagnostics.Counters
}

func (a observedAEAD) Open(dst, nonce, ciphertext, additionalData []byte) ([]byte, error) {
	p, err := a.AEAD.Open(dst, nonce, ciphertext, additionalData)
	if err != nil {
		a.d.Record(diagnostics.AEADError)
	}
	return p, err
}
