//go:build yue_profile_vless && !yue_profile_hy2

package dispatcher

import (
	"testing"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/net"
)

func TestVLESSProfileExcludesRoleProtocolSniffers(t *testing.T) {
	if got := len(roleProtocolSniffers()); got != 0 {
		t.Fatalf("roleProtocolSniffers length = %d, want 0", got)
	}
}

func TestVLESSProfileSniffOutcomes(t *testing.T) {
	enableDiagnostics(t)
	ctx := t.Context()
	s := NewSniffer(ctx)
	if _, err := s.Sniff(ctx, nil, net.Network_UDP); err != common.ErrNoClue {
		t.Fatalf("empty packet error = %v", err)
	}
	if _, err := s.Sniff(ctx, make([]byte, 20), net.Network_UDP); err != errUnknownContent {
		t.Fatalf("unknown packet error = %v", err)
	}
	packet := make([]byte, 20)
	packet[0] = 0x41
	if _, err := NewSniffer(ctx).Sniff(ctx, packet, net.Network_UDP); err != nil {
		t.Fatal(err)
	}
	want := Diagnostics{VLESSProfile: SniffOutcomes{Matched: 1, NoClue: 1, Rejected: 1}}
	if got := SnapshotDiagnostics(); got != want {
		t.Fatalf("diagnostics = %+v, want %+v", got, want)
	}
}
