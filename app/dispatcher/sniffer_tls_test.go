package dispatcher

import (
	"encoding/binary"
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
)

func buildMTUTLSClientHello(sni string, paddingBytes int) []byte {
	sniBytes := []byte(sni)
	sniEntryLen := 3 + len(sniBytes)
	sniExt := make([]byte, 0, 4+2+sniEntryLen)
	sniExt = binary.BigEndian.AppendUint16(sniExt, 0x0000)
	sniExt = binary.BigEndian.AppendUint16(sniExt, uint16(2+sniEntryLen))
	sniExt = binary.BigEndian.AppendUint16(sniExt, uint16(sniEntryLen))
	sniExt = append(sniExt, 0x00)
	sniExt = binary.BigEndian.AppendUint16(sniExt, uint16(len(sniBytes)))
	sniExt = append(sniExt, sniBytes...)

	padExt := make([]byte, 4+paddingBytes)
	binary.BigEndian.PutUint16(padExt[0:2], 0x0015)
	binary.BigEndian.PutUint16(padExt[2:4], uint16(paddingBytes))

	exts := append(sniExt, padExt...)

	body := make([]byte, 0, 39+4+2+2+len(exts))
	body = append(body, 0x03, 0x03)
	body = append(body, make([]byte, 32)...)
	body = append(body, 0x00)
	body = append(body, 0x00, 0x02, 0x13, 0x01)
	body = append(body, 0x01, 0x00)
	body = binary.BigEndian.AppendUint16(body, uint16(len(exts)))
	body = append(body, exts...)

	hs := make([]byte, 4+len(body))
	hs[0] = 0x01
	hs[1] = byte(len(body) >> 16)
	hs[2] = byte(len(body) >> 8)
	hs[3] = byte(len(body))
	copy(hs[4:], body)

	record := make([]byte, 5+len(hs))
	record[0] = 0x16
	record[1] = 0x03
	record[2] = 0x01
	binary.BigEndian.PutUint16(record[3:5], uint16(len(hs)))
	copy(record[5:], hs)
	return record
}

func TestSnifferTLSMultiChunkMTUClientHello(t *testing.T) {
	ctx := t.Context()
	record := buildMTUTLSClientHello("mtu-split.example.org", 1700)
	sniffer := NewSniffer(ctx)

	// Simulate 3 TCP reads (exceeding the 2-attempt ErrNoClue budget):
	// the first two reads must return ErrProtoNeedMoreData and narrow to TLS.
	for _, cut := range []int{600, 1200} {
		res, err := sniffer.Sniff(ctx, record[:cut], net.Network_TCP)
		if res != nil || err != protocol.ErrProtoNeedMoreData {
			t.Fatalf("Sniff(cut=%d) = (%v, %v), want (nil, ErrProtoNeedMoreData)", cut, res, err)
		}
		if len(sniffer.sniffer) != 1 {
			t.Fatalf("expected sniffer list to narrow to 1 TLS sniffer, got %d", len(sniffer.sniffer))
		}
	}

	res, err := sniffer.Sniff(ctx, record, net.Network_TCP)
	if err != nil || res == nil {
		t.Fatalf("Sniff(full) = (%v, %v), want nil error", res, err)
	}
	if res.Protocol() != "tls" || res.Domain() != "mtu-split.example.org" {
		t.Fatalf("Sniff(full) = (%q, %q), want (tls, mtu-split.example.org)", res.Protocol(), res.Domain())
	}
}
