package pipe_test

import (
	"io"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/transport/pipe"
)

func TestBufferWatermark(t *testing.T) {
	r, w := pipe.New(pipe.WithSizeLimit(2), pipe.DiscardOverflow())
	check := func(want pipe.BufferWatermark) {
		t.Helper()
		if got := r.BufferWatermark(); got != want {
			t.Errorf("reader watermark = %+v, want %+v", got, want)
		}
		if got := w.BufferWatermark(); got != want {
			t.Errorf("writer watermark = %+v, want %+v", got, want)
		}
	}
	write := func(s string) {
		t.Helper()
		if err := w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte(s))}); err != nil {
			t.Fatal(err)
		}
	}

	want := pipe.BufferWatermark{LimitBytes: 2, DiscardOverflow: true}
	check(want)
	write("ab")
	want.BufferedBytes = 2
	check(want)
	write("c")
	want.BufferedBytes = 3
	want.Full = true
	check(want)
	write("discarded")
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	want.Closed = true
	check(want)
	data, err := r.ReadMultiBuffer()
	defer buf.ReleaseMulti(data)
	if err != nil || data.String() != "abc" {
		t.Fatalf("read %q, %v after inspection", data.String(), err)
	}
	want.BufferedBytes = 0
	want.Full = false
	check(want)
}

func TestInterruptedWatermark(t *testing.T) {
	r, w := pipe.New(pipe.WithSizeLimit(0))
	if err := w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("x"))}); err != nil {
		t.Fatal(err)
	}
	before := w.BufferWatermark()
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	r.Interrupt()
	if got := r.BufferWatermark(); got != (pipe.BufferWatermark{Closed: true, Interrupted: true}) {
		t.Fatalf("interrupted watermark = %+v", got)
	}
	if !before.Full || before.BufferedBytes != 1 || before.Closed {
		t.Fatalf("original watermark = %+v", before)
	}
	if _, err := r.ReadMultiBuffer(); err != io.ErrClosedPipe {
		t.Fatalf("read error = %v, want ErrClosedPipe", err)
	}
}
