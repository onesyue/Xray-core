package pipe_test

import (
	"io"
	"testing"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/transport/pipe"
)

func TestPipeSnapshot(t *testing.T) {
	r, w := pipe.New(pipe.WithSizeLimit(1), pipe.DiscardOverflow())
	r.ReturnAnError(io.EOF)
	common.Must(w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("a"))}))
	want := pipe.Snapshot{LimitBytes: 1, BufferedBytes: 1, DiscardOverflow: true}
	if got := r.Snapshot(); got != want {
		t.Fatalf("at limit: got %+v, want %+v", got, want)
	}
	common.Must(w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("b"))}))
	common.Must(w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("c"))}))
	common.Must(w.Close())
	want.BufferedBytes, want.Full, want.Closed = 2, true, true
	if got := w.Snapshot(); got != want || r.Snapshot() != got {
		t.Fatalf("after close: got %+v, want %+v on both ends", got, want)
	}
	if err := r.Recover(); err != io.EOF {
		t.Fatalf("pending error = %v, want EOF", err)
	}
	data, err := r.ReadMultiBuffer()
	defer buf.ReleaseMulti(data)
	if err != nil || data.String() != "ab" {
		t.Fatalf("read returned %q, %v", data.String(), err)
	}
	want.BufferedBytes, want.Full = 0, false
	if got := r.Snapshot(); got != want {
		t.Errorf("after read: got %+v, want %+v", got, want)
	}
}

func TestPipeSnapshotInterrupted(t *testing.T) {
	r, w := pipe.New()
	common.Must(w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("a"))}))
	r.Interrupt()
	want := pipe.Snapshot{LimitBytes: -1, Closed: true, Interrupted: true}
	if got := w.Snapshot(); got != want {
		t.Errorf("after interrupt: got %+v, want %+v", got, want)
	}
}
