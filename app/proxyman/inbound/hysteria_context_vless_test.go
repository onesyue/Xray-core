//go:build yue_profile_vless && !yue_profile_hy2

package inbound

import "testing"

func TestVLESSProfileUsesTransportNeutralListenContext(t *testing.T) {
	ctx, snapshot := WithDiagnostics(t.Context())
	if listen := roleInboundListenContext(nil, diagnosticsFromContext(ctx)); listen == nil || snapshot().HysteriaBindings != 0 {
		t.Fatal("VLESS listen context must remain transport-neutral")
	}
}
