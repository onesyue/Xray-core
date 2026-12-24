//go:build !yue_profile_vless

package dispatcher

import (
	"bytes"
	"testing"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
)

func TestQUICSniffOutcomes(t *testing.T) {
	enableDiagnostics(t)
	ctx := t.Context()
	// A non-Initial long header with a four-byte payload. A complete packet
	// still needs a subsequent Initial before a name can be identified.
	packet := []byte{0xd0, 0, 0, 0, 1, 0, 0, 4, 0, 0, 0, 0}
	for n := 0; n <= len(packet); n++ {
		var want error = errUnknownContent
		switch {
		case n == len(packet):
			want = protocol.ErrProtoNeedMoreData
		case n == 0 || n >= 8:
			want = common.ErrNoClue
		}
		if got, err := sniffQUIC(ctx, packet[:n]); got != nil || err != want {
			t.Fatalf("prefix %d returned %T, %v, want %v", n, got, err, want)
		}
	}
	// This malformed Initial reaches the in-place decoder. The public API
	// must preserve all caller bytes, including on rejection.
	malformed := append([]byte{0xc0, 0, 0, 0, 1, 0, 0, 0, 20}, make([]byte, 20)...)
	before := bytes.Clone(malformed)
	if got, err := NewSniffer(ctx).Sniff(ctx, malformed, net.Network_UDP); got != nil || err != errUnknownContent {
		t.Fatalf("malformed Initial returned %T, %v", got, err)
	}
	if !bytes.Equal(malformed, before) {
		t.Fatal("sniffer modified the input packet")
	}
	want := Diagnostics{QUIC: SniffOutcomes{NoClue: 5, NeedMore: 1, Rejected: 8}}
	if got := SnapshotDiagnostics(); got != want {
		t.Fatalf("diagnostics = %+v, want %+v", got, want)
	}
}
