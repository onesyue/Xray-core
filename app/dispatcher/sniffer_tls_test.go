package dispatcher

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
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

type chunkedTimeoutReader struct {
	chunks [][]byte
	idx    int
}

func (r *chunkedTimeoutReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	return r.ReadMultiBufferTimeout(0)
}

func (r *chunkedTimeoutReader) ReadMultiBufferTimeout(time.Duration) (buf.MultiBuffer, error) {
	if r.idx >= len(r.chunks) {
		return nil, io.EOF
	}
	chunk := r.chunks[r.idx]
	r.idx++
	return buf.MergeBytes(nil, chunk), nil
}

func TestDispatcherSnifferLoopMultiChunkMTUClientHello(t *testing.T) {
	ctx := t.Context()
	record := buildMTUTLSClientHello("loop-mtu.example.org", 1900)
	if len(record) <= 1800 {
		t.Fatalf("expected >1800B ClientHello, got %d", len(record))
	}

	// Split across 4 TCP reads (exceeds the 2-attempt ErrNoClue budget).
	chunks := [][]byte{
		record[:500],
		record[500:1000],
		record[1000:1500],
		record[1500:],
	}
	src := &chunkedTimeoutReader{chunks: chunks}
	cReader := &cachedReader{reader: src}

	res, err := sniffer(ctx, cReader, false, net.Network_TCP)
	if err != nil || res == nil {
		t.Fatalf("sniffer() = (%v, %v), want valid TLS sniff result", res, err)
	}
	if res.Protocol() != "tls" || res.Domain() != "loop-mtu.example.org" {
		t.Fatalf("sniffer() = (%q, %q), want (tls, loop-mtu.example.org)", res.Protocol(), res.Domain())
	}
	if src.idx != len(chunks) {
		t.Fatalf("reads = %d, want %d chunks consumed", src.idx, len(chunks))
	}

	// All sniffed bytes must remain cached losslessly for downstream replay.
	var replayed []byte
	for {
		mb, rerr := cReader.ReadMultiBuffer()
		for _, b := range mb {
			replayed = append(replayed, b.Bytes()...)
		}
		buf.ReleaseMulti(mb)
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			t.Fatalf("replay ReadMultiBuffer error: %v", rerr)
		}
	}
	if !bytes.Equal(replayed, record) {
		t.Fatalf("replayed %d bytes != original %d bytes", len(replayed), len(record))
	}

	t.Run("invalid TLS version fails fast on first chunk", func(t *testing.T) {
		bad := append([]byte(nil), record...)
		bad[2] = 0x00 // SSL 3.0 record minor is rejected by SniffTLS
		badSrc := &chunkedTimeoutReader{chunks: [][]byte{bad[:500], bad[500:]}}
		badReader := &cachedReader{reader: badSrc}

		res, err := sniffer(ctx, badReader, false, net.Network_TCP)
		if res != nil || !errors.Is(err, errUnknownContent) {
			t.Fatalf("invalid TLS sniffer() = (%v, %v), want (nil, errUnknownContent)", res, err)
		}
		if badSrc.idx != 1 {
			t.Fatalf("expected fail-fast after 1 read, consumed %d reads", badSrc.idx)
		}
	})
}
