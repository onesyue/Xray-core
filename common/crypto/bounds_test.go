package crypto

import (
	"bytes"
	"io"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/protocol"
)

type fixedPadding uint16

func (p fixedPadding) MaxPaddingLen() uint16  { return uint16(p) }
func (p fixedPadding) NextPaddingLen() uint16 { return uint16(p) }

func testAuthenticator() *AEADAuthenticator {
	aead := NewAesGcm(make([]byte, 16))
	return &AEADAuthenticator{AEAD: aead, NonceGenerator: GenerateAEADNonceWithSize(aead.NonceSize())}
}

func TestAuthenticationBounds(t *testing.T) {
	for _, tc := range []struct{ size, padding uint16 }{
		{1, 2}, {15, 0}, {0, 65520}, {buf.Size + 1, buf.Size + 2},
	} {
		header := PlainChunkSizeParser{}.Encode(tc.size, make([]byte, 2))
		r := NewAuthenticationReader(testAuthenticator(), PlainChunkSizeParser{}, bytes.NewReader(header), protocol.TransferTypeStream, fixedPadding(tc.padding))
		mb, err := r.ReadMultiBuffer()
		if err == nil || err == io.EOF || mb != nil {
			t.Error("invalid frame length was not rejected before reading the body")
		}
	}
}

func TestEmptyFrameSealFailure(t *testing.T) {
	auth := testAuthenticator()
	auth.NonceGenerator = GenerateEmptyBytes()
	var dst bytes.Buffer
	w := NewAuthenticationWriter(auth, PlainChunkSizeParser{}, &dst, protocol.TransferTypeStream, nil)
	mb := buf.MultiBuffer{buf.New()}
	if err := w.WriteMultiBuffer(mb); err == nil || dst.Len() != 0 {
		t.Error("failed seal must not emit a terminator")
	}
	if mb[0] != nil {
		t.Error("empty input buffer was not released")
	}
}

func TestAuthenticationPayloadBounds(t *testing.T) {
	auth := testAuthenticator()
	for _, extra := range []int{1, 0} {
		padding := fixedPadding(buf.Size - auth.Overhead() - 2 + extra)
		var dst bytes.Buffer
		w := NewAuthenticationWriter(auth, PlainChunkSizeParser{}, &dst, protocol.TransferTypeStream, padding)
		mb := buf.MergeBytes(nil, []byte{1})
		if err := w.WriteMultiBuffer(mb); err == nil || dst.Len() != 0 || mb[0] != nil {
			t.Error("no room for stream payload")
		}
	}
}

func TestChunkLimit(t *testing.T) {
	const limit = ^uint32(0)
	src := bytes.NewReader([]byte{0, 1, 1})
	r := NewChunkStreamReaderWithChunkCount(PlainChunkSizeParser{}, src, limit)
	r.numChunk = limit
	for range 2 {
		if mb, err := r.ReadMultiBuffer(); err != io.EOF || mb != nil || src.Len() != 3 {
			t.Fatal("chunk limit wrapped or consumed input")
		}
	}
}

func TestDecodeBounds(t *testing.T) {
	for _, length := range []int{0, 1} {
		if _, err := (PlainChunkSizeParser{}).Decode(make([]byte, length)); err == nil {
			t.Error("short header accepted")
		}
	}
}

func TestAuthenticatedDecodeBounds(t *testing.T) {
	for _, raw := range [][]byte{{1}, {0, 1, 2}} {
		header, err := testAuthenticator().Seal(nil, raw)
		if err != nil {
			t.Fatal("test header could not be constructed")
		}
		p := &AEADChunkSizeParser{Auth: testAuthenticator()}
		if _, err := p.Decode(header); err == nil {
			t.Error("invalid authenticated header accepted")
		}
	}
}

type testStream struct{}

func (testStream) XORKeyStream(dst, src []byte) {
	for i, b := range src {
		dst[i] = b ^ 1
	}
}

type testWriter func([]byte) (int, error)

func (f testWriter) Write(p []byte) (int, error) { return f(p) }

func TestCryptionWrite(t *testing.T) {
	data := []byte{1, 2}
	var dst bytes.Buffer
	w := NewCryptionWriter(testStream{}, &dst)
	if n, err := w.Write(data); n != 2 || err != nil || !bytes.Equal(dst.Bytes(), []byte{0, 3}) || !bytes.Equal(data, []byte{1, 2}) {
		t.Error("write corrupted its input or produced incorrect output")
	}
	w = NewCryptionWriter(testStream{}, testWriter(func([]byte) (int, error) { return 1, io.ErrClosedPipe }))
	if n, err := w.Write(data); n != 1 || err != io.ErrClosedPipe || !bytes.Equal(data, []byte{1, 2}) {
		t.Error("partial write lost progress or modified input")
	}
}

type oversizedHeader struct{ PlainChunkSizeParser }

func (oversizedHeader) SizeBytes() int32 { return buf.Size + 1 }

func TestChunkHeaderBounds(t *testing.T) {
	w := NewChunkStreamWriter(oversizedHeader{}, io.Discard)
	mb := buf.MergeBytes(nil, []byte{1})
	if err := w.WriteMultiBuffer(mb); err == nil || mb[0] != nil {
		t.Fatal("invalid header did not release input")
	}
}

func TestInvalidIOCounts(t *testing.T) {
	for _, n := range []int{-1, 0, 2} {
		w := NewCryptionWriter(testStream{}, testWriter(func([]byte) (int, error) { return n, nil }))
		if written, err := w.Write([]byte{1}); written != 0 || err != io.ErrShortWrite {
			t.Fatal("invalid write count")
		}
		if n != 0 {
			r := NewCryptionReader(testStream{}, testReader(func([]byte) (int, error) { return n, nil }))
			if read, err := r.Read(make([]byte, 1)); read != 0 || err == nil {
				t.Fatal("invalid read count")
			}
		}
	}
}

func TestAuthenticatedHeaderRoundTrip(t *testing.T) {
	enc := &AEADChunkSizeParser{Auth: testAuthenticator()}
	dec := &AEADChunkSizeParser{Auth: testAuthenticator()}
	for _, size := range []uint16{0, 1, 15, 16, 17, ^uint16(0)} {
		header := enc.Encode(size, make([]byte, enc.SizeBytes()))
		if got, err := dec.Decode(header); got != size || err != nil {
			t.Error("header did not round trip")
		}
	}
}

func TestHeaderSealFailure(t *testing.T) {
	auth := testAuthenticator()
	auth.NonceGenerator = GenerateEmptyBytes()
	header := &AEADChunkSizeParser{Auth: auth}
	var d StreamDiagnostics
	var dst bytes.Buffer
	aw := NewAuthenticationWriter(testAuthenticator(), header, &dst, protocol.TransferTypeStream, nil)
	aw.SetDiagnostics(&d)
	if err := aw.WriteMultiBuffer(nil); err == nil {
		t.Error("expected authenticated header error")
	}
	cw := NewChunkStreamWriter(header, &dst)
	cw.SetDiagnostics(&d)
	if err := cw.WriteMultiBuffer(buf.MergeBytes(nil, []byte{1})); err == nil {
		t.Error("expected chunk header error")
	}
	if dst.Len() != 0 || d.Snapshot() != (StreamSnapshot{SealErrors: 2}) {
		t.Error("unexpected output or header failure counters")
	}
}
