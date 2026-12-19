package crypto

import (
	"bytes"
	"io"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/protocol"
)

type testReader func([]byte) (int, error)

func (f testReader) Read(p []byte) (int, error) { return f(p) }

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func (failingWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	buf.ReleaseMulti(mb)
	return io.ErrClosedPipe
}

func TestStreamDiagnostics(t *testing.T) {
	var d StreamDiagnostics
	r := NewCryptionReader(testStream{}, testReader(func([]byte) (int, error) { return 0, io.ErrClosedPipe }))
	read := func() {
		t.Helper()
		if _, err := r.Read(make([]byte, 1)); err != io.ErrClosedPipe {
			t.Fatal("read error changed")
		}
	}
	if r.target.Load() != nil {
		t.Fatal("diagnostics enabled by default")
	}
	read()
	r.SetDiagnostics(&d)
	read()
	r.SetDiagnostics(nil)
	read()
	w := NewCryptionWriter(testStream{}, failingWriter{})
	w.SetDiagnostics(&d)
	if _, err := w.Write([]byte{1}); err != io.ErrClosedPipe {
		t.Fatal("write error changed")
	}
	if err := w.WriteMultiBuffer(buf.MergeBytes(nil, []byte{1})); err != io.ErrClosedPipe {
		t.Fatal("multi-buffer write error changed")
	}
	chunkWriter := NewChunkStreamWriter(PlainChunkSizeParser{}, failingWriter{})
	chunkWriter.SetDiagnostics(&d)
	if err := chunkWriter.WriteMultiBuffer(nil); err != io.ErrClosedPipe {
		t.Fatal("chunk write error changed")
	}
	aw := NewAuthenticationWriter(testAuthenticator(), PlainChunkSizeParser{}, failingWriter{}, protocol.TransferTypeStream, nil)
	aw.SetDiagnostics(&d)
	if err := aw.WriteMultiBuffer(nil); err != io.ErrClosedPipe {
		t.Fatal("authenticated write error changed")
	}
	want := StreamSnapshot{ReadErrors: 1, WriteErrors: 4}
	s := d.Snapshot()
	if s != want {
		t.Fatalf("unexpected I/O counters: %+v", s)
	}
	s.ReadErrors++
	if d.Snapshot() != want {
		t.Error("snapshot modified the collector")
	}
}

func TestStreamFrameDiagnostics(t *testing.T) {
	var d StreamDiagnostics
	for _, input := range [][]byte{nil, {0, 0}, {0}, {0, 3}} {
		r := NewChunkStreamReader(PlainChunkSizeParser{}, bytes.NewReader(input))
		r.SetDiagnostics(&d)
		if mb, err := r.ReadMultiBuffer(); mb != nil || err == nil {
			t.Fatal("unexpected chunk result")
		}
	}
	for _, input := range [][]byte{
		nil, {0, 16}, // Clean EOF and terminator.
		{0, 17, 1}, // Truncated body.
		{0, 1},     // Invalid frame size.
		append([]byte{0, 17}, make([]byte, 17)...), // Failed Open.
	} {
		r := NewAuthenticationReader(testAuthenticator(), PlainChunkSizeParser{}, bytes.NewReader(input), protocol.TransferTypeStream, nil)
		r.SetDiagnostics(&d)
		if mb, err := r.ReadMultiBuffer(); mb != nil || err == nil {
			t.Fatal("unexpected authenticated frame result")
		}
	}
	auth := testAuthenticator()
	auth.NonceGenerator = GenerateEmptyBytes()
	for _, mode := range []protocol.TransferType{protocol.TransferTypeStream, protocol.TransferTypePacket} {
		w := NewAuthenticationWriter(auth, PlainChunkSizeParser{}, io.Discard, mode, nil)
		w.SetDiagnostics(&d)
		err := w.WriteMultiBuffer(buf.MergeBytes(nil, []byte{1}))
		if (err == nil) != (mode == protocol.TransferTypePacket) {
			t.Fatal("seal failure changed the packet drop policy")
		}
	}
	want := StreamSnapshot{Truncated: 3, FrameErrors: 1, OpenErrors: 1, SealErrors: 2}
	if s := d.Snapshot(); s != want {
		t.Fatalf("unexpected frame counters: %+v", s)
	}
}

func TestConcurrentStreamDiagnostics(t *testing.T) {
	var d StreamDiagnostics
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			w := NewCryptionWriter(testStream{}, failingWriter{})
			w.SetDiagnostics(&d)
			_, _ = w.Write([]byte{1})
			if d.Snapshot().WriteErrors == 0 {
				t.Error("lost write error")
			}
		})
	}
	wg.Wait()
	if d.Snapshot() != (StreamSnapshot{WriteErrors: 16}) {
		t.Fatal("shared collector lost updates")
	}
}
