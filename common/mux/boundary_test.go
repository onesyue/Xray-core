package mux

import (
	"bytes"
	"encoding/binary"
	"io"
	"strings"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
)

func TestFrameReuse(t *testing.T) {
	f := FrameMetadata{
		Target:   net.UDPDestination(net.DomainAddress("example.invalid"), 1),
		GlobalID: [8]byte{1}, Inbound: &session.Inbound{},
	}
	if err := f.Unmarshal(bytes.NewReader([]byte{0, 4, 0, 2, byte(SessionStatusKeep), 0}), false); err != nil {
		t.Fatal("valid continuation rejected")
	}
	if f != (FrameMetadata{SessionID: 2, SessionStatus: SessionStatusKeep}) {
		t.Fatal("continuation retained state from previous frame")
	}
}

func TestFrameTruncatedBody(t *testing.T) {
	var f FrameMetadata
	if err := f.Unmarshal(bytes.NewReader([]byte{0, 4}), false); err != io.ErrUnexpectedEOF {
		t.Error("missing metadata treated as clean EOF")
	}
	if err := f.Unmarshal(bytes.NewReader(nil), false); err != io.EOF {
		t.Error("clean metadata EOF changed")
	}
	for _, data := range [][]byte{nil, {0}, {0, 2}, {0, 2, 1}} {
		packet := NewPacketReader(bytes.NewReader(data), &net.Destination{})
		if err := buf.Copy(packet, buf.Discard); err == nil {
			t.Errorf("accepted truncated packet with %d input bytes", len(data))
		}
		stream := NewStreamReader(&buf.BufferedReader{Reader: buf.NewReader(bytes.NewReader(data))})
		if err := buf.Copy(stream, buf.Discard); err == nil {
			t.Errorf("accepted truncated stream with %d input bytes", len(data))
		}
	}
}

func TestPacketErrorIsTerminal(t *testing.T) {
	raw := bytes.NewReader([]byte{byte(buf.Size >> 8), 1, 0, 1, 1})
	r := NewPacketReader(raw, &net.Destination{})
	if mb, err := r.ReadMultiBuffer(); err == nil || mb != nil {
		t.Fatal("oversized packet accepted")
	}
	mb, err := r.ReadMultiBuffer()
	defer buf.ReleaseMulti(mb)
	if err != io.EOF || raw.Len() != 3 {
		t.Fatal("packet reader consumed another frame after failure")
	}
}

func TestFrameLimitsAndFollowingFrame(t *testing.T) {
	for _, size := range []int{0, 1, buf.Size, buf.Size + 1, 65535} {
		data := make([]byte, size+2)
		binary.BigEndian.PutUint16(data, uint16(size))
		data = append(data, 0, 1, 7)
		reader := &buf.BufferedReader{Reader: buf.NewReader(bytes.NewReader(data))}
		var sc buf.SizeCounter
		if err := buf.Copy(NewStreamReader(reader), buf.Discard, buf.CountSize(&sc)); err != nil || sc.Size != int64(size) {
			t.Fatalf("stream length mismatch at %d", size)
		}
		next := NewPacketReader(reader, &net.Destination{})
		mb, err := next.ReadMultiBuffer()
		if err != nil || mb.Len() != 1 || mb[0].Byte(0) != 7 {
			t.Fatalf("next frame lost after %d", size)
		}
		buf.ReleaseMulti(mb)
		if _, err := next.ReadMultiBuffer(); err != io.EOF {
			t.Fatal("packet reader did not stop")
		}
		if size <= buf.Size {
			packet := NewPacketReader(bytes.NewReader(data), &net.Destination{})
			mb, err := packet.ReadMultiBuffer()
			if err != nil || len(mb) != 1 || int(mb.Len()) != size {
				t.Fatalf("packet length mismatch at %d", size)
			}
			buf.ReleaseMulti(mb)
		}
	}
}

func TestFrameDiagnostics(t *testing.T) {
	want := SnapshotDiagnostics()
	var f FrameMetadata
	limit := make([]byte, 514)
	limit[0], limit[4] = 2, byte(SessionStatusKeepAlive)
	if err := f.Unmarshal(bytes.NewReader(limit), false); err != nil {
		t.Fatal("metadata at limit rejected")
	}
	if err := f.Unmarshal(bytes.NewReader(nil), false); err != io.EOF || SnapshotDiagnostics() != want {
		t.Fatal("normal frame or clean EOF counted")
	}
	for _, data := range [][]byte{{2, 1}, {0, 3, 0, 0, 0}, {0, 4, 0, 0, byte(SessionStatusNew), 0}} {
		if err := f.Unmarshal(bytes.NewReader(data), false); err == nil {
			t.Fatal("invalid metadata accepted")
		}
		want.InvalidMetadata++
	}
	if err := f.Unmarshal(bytes.NewReader([]byte{0, 4, 0, 0, 0xff, 0}), false); err != nil {
		t.Fatal("unknown status must still reach the worker")
	}
	want.UnknownStatus++
	for _, data := range [][]byte{{0}, {0, 4}, {0, 4, 0}} {
		if err := f.Unmarshal(bytes.NewReader(data), false); err != io.ErrUnexpectedEOF {
			t.Fatal("expected truncated metadata")
		}
		want.TruncatedFrames++
	}
	if _, err := NewPacketReader(bytes.NewReader([]byte{0xff, 0xff}), &net.Destination{}).ReadMultiBuffer(); err == nil {
		t.Fatal("oversize packet accepted")
	}
	want.OversizedPackets++
	r := &buf.BufferedReader{Reader: buf.NewReader(bytes.NewReader([]byte{0, 1}))}
	if err := buf.Copy(NewStreamReader(r), buf.Discard); err == nil {
		t.Fatal("expected truncated stream")
	}
	want.TruncatedFrames++
	if SnapshotDiagnostics() != want {
		t.Fatal("unexpected frame counters")
	}
}

type wrappedEOFReader struct{}

func (wrappedEOFReader) Read([]byte) (int, error) {
	return 0, errors.New("synthetic").Base(io.EOF)
}

func TestWrappedFrameEOF(t *testing.T) {
	want := SnapshotDiagnostics()
	partial := func() io.Reader {
		return io.MultiReader(bytes.NewReader([]byte{0, 2, 1}), wrappedEOFReader{})
	}
	for _, r := range []buf.Reader{
		NewPacketReader(partial(), &net.Destination{}),
		NewStreamReader(&buf.BufferedReader{Reader: buf.NewReader(partial())}),
	} {
		if err := buf.Copy(r, buf.Discard); err == nil || errors.Cause(err) != io.ErrUnexpectedEOF {
			t.Error("wrapped EOF hid a truncated frame")
		}
		want.TruncatedFrames++
	}
	if SnapshotDiagnostics() != want {
		t.Error("wrong truncation count")
	}
}

func TestFrameEncodingErrorReleasesData(t *testing.T) {
	b := buf.New()
	b.WriteByte(1)
	defer b.Release()
	meta := FrameMetadata{
		SessionStatus: SessionStatusNew,
		Target:        net.TCPDestination(net.DomainAddress(strings.Repeat("a", 513)), 1),
	}
	if err := writeMetaWithFrame(buf.Discard, meta, buf.MultiBuffer{b}); err == nil {
		t.Fatal("expected metadata encoding failure")
	}
	if b.Cap() != 0 {
		t.Fatal("encoding failure retained packet")
	}
}
