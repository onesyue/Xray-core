package buf

import (
	"bytes"
	"sync"
	"testing"
)

func TestBufferDiagnostics(t *testing.T) {
	want := SnapshotDiagnostics()
	b := New()
	defer b.Release()
	b.Extend(Size - 1)
	if n, err := b.Write([]byte{1, 2}); n != 1 || err != ErrBufferFull {
		t.Fatal("partial write behavior changed")
	}
	if b.WriteByte(3) != ErrBufferFull {
		t.Fatal("full buffer accepted a byte")
	}
	if _, err := b.ReadFullFrom(bytes.NewReader(nil), 1); err == nil {
		t.Fatal("full buffer accepted a read")
	}
	want.WritePressure += 2
	want.ReadPressure++
	mb := MultiBuffer{FromBytes([]byte{1, 2})}
	rest, n := SplitBytes(mb, make([]byte, 1))
	if n != 1 || rest.Len() != 1 {
		t.Fatal("stream suffix lost")
	}
	SplitFirstBytes(rest, make([]byte, 1))
	if SnapshotDiagnostics() != want {
		t.Fatal("pressure counts incorrect or complete packet counted as truncated")
	}
}

func TestConcurrentBufferSnapshots(t *testing.T) {
	want := SnapshotDiagnostics()
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			mb := MultiBuffer{FromBytes([]byte{1, 2})}
			SplitFirstBytes(mb, make([]byte, i%2))
			_ = SnapshotDiagnostics()
		})
	}
	wg.Wait()
	want.Truncations += 16
	if SnapshotDiagnostics() != want {
		t.Fatal("lost concurrent truncation counts")
	}
}
