package dispatcher

import (
	"testing"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/net"
)

func TestSniffTruncatedThenComplete(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		name    string
		network net.Network
		packet  []byte
		want    string
	}{
		{"http", net.Network_TCP, []byte("GET / HTTP/1.1\r\nHost: example.test\r\n\r\n"), "http1"},
		{"utp", net.Network_UDP, append([]byte{0x41}, make([]byte, 19)...), "bittorrent"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewSniffer(ctx)
			for _, n := range []int{0, 1} {
				if got, err := s.Sniff(ctx, tc.packet[:n], tc.network); got != nil || err != common.ErrNoClue {
					t.Fatalf("prefix %d returned %T, %v", n, got, err)
				}
			}
			got, err := s.Sniff(ctx, tc.packet, tc.network)
			if err != nil || got == nil || got.Protocol() != tc.want {
				t.Fatalf("complete packet returned %T, %v", got, err)
			}
		})
	}
}
