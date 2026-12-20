package buf

import (
	"bytes"
	"io"
	"testing"
	"time"
)

type interleavedWriter struct {
	started chan struct{}
	resume  chan struct{}
}

func (w *interleavedWriter) Write(p []byte) (int, error) {
	if len(p) != 1 {
		return 0, io.ErrShortWrite
	}
	if p[0] == 1 {
		close(w.started)
		<-w.resume
	}
	return 1, nil
}

func TestConcurrentBufferDescriptors(t *testing.T) {
	sink := &interleavedWriter{make(chan struct{}), make(chan struct{})}
	w := &BufferToBytesWriter{Writer: sink}
	pair := func(v byte) MultiBuffer {
		a, b := New(), New()
		a.WriteByte(v)
		b.WriteByte(v + 1)
		return MultiBuffer{a, b}
	}
	first, second := pair(1), pair(3)
	done := make(chan error, 1)
	go func() { done <- w.WriteMultiBuffer(first) }()
	<-sink.started
	err := w.WriteMultiBuffer(second)
	close(sink.resume)
	if firstErr := <-done; firstErr != nil || err != nil {
		t.Fatal("overlapping writes shared or cleared descriptors")
	}
	if first[0] != nil || first[1] != nil || second[0] != nil || second[1] != nil {
		t.Fatal("input buffers not released")
	}
}

type retainingWriter struct {
	io.Writer
	held MultiBuffer
}

func (w *retainingWriter) WriteMultiBuffer(mb MultiBuffer) error {
	w.held = mb
	return io.ErrClosedPipe
}

func TestBufferedReaderTransfersOnError(t *testing.T) {
	r := &BufferedReader{Buffer: MergeBytes(nil, []byte{1})}
	w := &retainingWriter{}
	_, err := r.WriteTo(w)
	defer ReleaseMulti(w.held)
	if err != io.ErrClosedPipe || r.Buffer != nil || w.held.Len() != 1 {
		t.Fatal("failed write left the reader holding transferred buffers")
	}
}

func TestBufferedWriterReleasesEmptyInput(t *testing.T) {
	w := NewBufferedWriter(Discard)
	defer w.SetBuffered(false)
	b := New()
	mb := MultiBuffer{b}
	if err := w.WriteMultiBuffer(mb); err != nil || b.Cap() != 0 || mb[0] != nil {
		t.Fatal("empty buffer not released")
	}
}

func TestReadFullFromBounds(t *testing.T) {
	b := New()
	defer b.Release()
	b.Extend(Size - 1)
	src := bytes.NewReader([]byte{1})
	for _, size := range []int32{2, -1, 1<<31 - 1} {
		if n, err := b.ReadFullFrom(src, size); n != 0 || err == nil || src.Len() != 1 || b.Available() != 1 {
			t.Fatal("invalid read changed the input or buffer")
		}
	}
	if n, err := b.ReadFullFrom(src, 1); n != 1 || err != nil || !b.IsFull() {
		t.Fatal("exact fit rejected")
	}
}

func TestSplitLargeFrame(t *testing.T) {
	src := FromBytes(make([]byte, Size+2))
	tail, head := SplitSize(MultiBuffer{src}, Size+1)
	defer ReleaseMulti(head)
	defer ReleaseMulti(tail)
	if head.Len() != Size+1 || tail.Len() != 1 {
		t.Fatal("wrong split across standard buffer size")
	}
}

type finalRead struct{}

func (finalRead) ReadMultiBuffer() (MultiBuffer, error) {
	return MergeBytes(nil, []byte{1, 2, 3}), io.ErrClosedPipe
}

func TestBufferedReaderFinalData(t *testing.T) {
	r := &BufferedReader{Reader: finalRead{}}
	var one [1]byte
	if n, err := r.Read(one[:]); n != 1 || one[0] != 1 || err != nil {
		t.Fatal("lost data accompanying an error")
	}
	mb, err := r.ReadAtMost(1)
	defer ReleaseMulti(mb)
	if err != nil || mb.Len() != 1 || mb[0].Byte(0) != 2 {
		t.Fatal("failed to split final buffer")
	}
	var dst bytes.Buffer
	if n, err := r.WriteTo(&dst); n != 1 || err != io.ErrClosedPipe || !bytes.Equal(dst.Bytes(), []byte{3}) {
		t.Fatal("lost final byte or deferred error")
	}
}

type failedRead struct{ mb MultiBuffer }

func (r failedRead) ReadMultiBuffer() (MultiBuffer, error) { return r.mb, io.ErrClosedPipe }
func (r failedRead) ReadMultiBufferTimeout(time.Duration) (MultiBuffer, error) {
	return r.ReadMultiBuffer()
}

func TestCopyReleasesUnforwardedBuffers(t *testing.T) {
	empty := New()
	if err := Copy(failedRead{MultiBuffer{empty}}, Discard); err == nil || empty.Cap() != 0 {
		t.Error("copy retained an empty buffer")
	}
	data := New()
	data.WriteByte(1)
	if err := CopyOnceTimeout(failedRead{MultiBuffer{data}}, Discard, 0); err != io.ErrClosedPipe || data.Cap() != 0 {
		t.Error("failed timed read retained discarded data")
	}
}
