package dispatcher_test

import (
	"io"
	"sync"
	"testing"
	"time"

	. "github.com/xtls/xray-core/app/dispatcher"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/transport/pipe"
)

type TestCounter int64

func (c *TestCounter) Value() int64 {
	return int64(*c)
}

type staticTimeoutReader struct {
	payload []byte
}

func (r *staticTimeoutReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	return buf.MergeBytes(nil, r.payload), io.EOF
}

func (r *staticTimeoutReader) ReadMultiBufferTimeout(time.Duration) (buf.MultiBuffer, error) {
	return r.ReadMultiBuffer()
}

func (c *TestCounter) Add(v int64) int64 {
	x := int64(*c) + v
	*c = TestCounter(x)
	return x
}

func TestAccountingWrappersAndCounterDiscovery(t *testing.T) {
	var native, legacy TestCounter
	writer := &AccountingWriter{
		Counter: &native,
		Writer: &SizeStatWriter{
			Counter: &legacy,
			Writer:  buf.Discard,
		},
	}
	common.Must(writer.WriteMultiBuffer(buf.MergeBytes(nil, []byte("abcd"))))
	if native.Value() != 4 || legacy.Value() != 4 {
		t.Fatalf("buffered counters = native:%d legacy:%d, want 4/4", native.Value(), legacy.Value())
	}
	if got := FindAccountingCounter(writer); got != &native {
		t.Fatalf("FindAccountingCounter() = %T, want native counter", got)
	}
	if got := FindSizeStatCounter(writer); got != &legacy {
		t.Fatalf("FindSizeStatCounter() = %T, want legacy counter", got)
	}

	var uplink TestCounter
	reader := &AccountingReader{
		Counter: &uplink,
		Reader:  &staticTimeoutReader{payload: []byte("uplink")},
	}
	mb, err := reader.ReadMultiBufferTimeout(time.Second)
	buf.ReleaseMulti(mb)
	if err != io.EOF {
		t.Fatalf("ReadMultiBufferTimeout() error = %v, want EOF", err)
	}
	if uplink.Value() != 6 {
		t.Fatalf("uplink counter = %d, want 6", uplink.Value())
	}
}

func (c *TestCounter) Set(v int64) int64 {
	*c = TestCounter(v)
	return v
}

func TestStatsWriter(t *testing.T) {
	var c TestCounter
	writer := &SizeStatWriter{
		Counter: &c,
		Writer:  buf.Discard,
	}

	mb := buf.MergeBytes(nil, []byte("abcd"))
	common.Must(writer.WriteMultiBuffer(mb))

	mb = buf.MergeBytes(nil, []byte("efg"))
	common.Must(writer.WriteMultiBuffer(mb))

	if c.Value() != 7 {
		t.Fatal("unexpected counter value. want 7, but got ", c.Value())
	}
}

type failingStatsWriter struct{}

func (failingStatsWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	buf.ReleaseMulti(mb)
	return io.ErrClosedPipe
}

func (failingStatsWriter) Close() error { return io.ErrUnexpectedEOF }

func TestStatsWriterLifecycleDiagnostics(t *testing.T) {
	var counter TestCounter
	w := &AccountingWriter{Writer: &SizeStatWriter{Counter: &counter, Writer: failingStatsWriter{}}}
	SetDiagnosticsEnabled(true)
	t.Cleanup(func() { SetDiagnosticsEnabled(false) })
	if err := w.WriteMultiBuffer(buf.MergeBytes(nil, []byte("data"))); err != io.ErrClosedPipe {
		t.Fatalf("write error = %v", err)
	}
	if counter.Value() != 4 {
		t.Fatalf("attempted bytes = %d", counter.Value())
	}
	SetDiagnosticsEnabled(true)
	if err := w.Close(); err != io.ErrUnexpectedEOF {
		t.Fatalf("close error = %v", err)
	}
	w.Interrupt()
	want := Diagnostics{WriterWrites: 2, WriterErrors: 2, WriterCloses: 2, WriterCloseErrors: 2, WriterInterrupts: 2}
	if got := SnapshotDiagnostics(); got != want {
		t.Fatalf("diagnostics = %+v, want %+v", got, want)
	}
	SetDiagnosticsEnabled(false)
	if got := SnapshotDiagnostics(); got != (Diagnostics{}) {
		t.Fatalf("disabled diagnostics = %+v", got)
	}
	SetDiagnosticsEnabled(true)
	if got := SnapshotDiagnostics(); got != (Diagnostics{}) {
		t.Fatalf("new interval inherited %+v", got)
	}
}

func TestStatsNilEndpoints(t *testing.T) {
	for _, w := range []buf.Writer{
		(*SizeStatWriter)(nil), (*AccountingWriter)(nil),
		&SizeStatWriter{}, &AccountingWriter{Writer: (*pipe.Writer)(nil)},
	} {
		mb := buf.MergeBytes(nil, []byte{1})
		if err := w.WriteMultiBuffer(mb); err != io.ErrClosedPipe || mb[0] != nil {
			t.Fatalf("%T failed to release a rejected buffer, err = %v", w, err)
		}
		if err := common.Close(w); err != nil {
			t.Fatal(err)
		}
		common.Interrupt(w)
		if FindSizeStatCounter(w) != nil || FindAccountingCounter(w) != nil {
			t.Fatalf("unexpected counter on %T", w)
		}
	}
	r := &AccountingReader{Reader: (*pipe.Reader)(nil)}
	if _, err := r.ReadMultiBuffer(); err != io.ErrClosedPipe {
		t.Fatalf("read error = %v", err)
	}
	if _, err := r.ReadMultiBufferTimeout(time.Second); err != io.ErrClosedPipe {
		t.Fatalf("timed read error = %v", err)
	}
	r.Interrupt()
	common.Must(r.Close())
}

func TestStatsDisabledAllocations(t *testing.T) {
	w := &SizeStatWriter{Writer: &AccountingWriter{Writer: buf.Discard}}
	if allocs := testing.AllocsPerRun(1000, func() {
		common.Must(w.WriteMultiBuffer(nil))
		common.Must(w.Close())
		w.Interrupt()
	}); allocs != 0 {
		t.Fatalf("disabled writer diagnostics allocated %v times", allocs)
	}
	if got := SnapshotDiagnostics(); got != (Diagnostics{}) {
		t.Fatalf("disabled diagnostics = %+v", got)
	}
}

func TestStatsConcurrentWriteCloseAndToggle(t *testing.T) {
	t.Cleanup(func() { SetDiagnosticsEnabled(false) })
	r, dst := pipe.New(pipe.WithSizeLimit(1))
	defer r.Interrupt()
	w := &AccountingWriter{Writer: &SizeStatWriter{Writer: dst}}
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 100 {
			SetDiagnosticsEnabled(true)
			_ = SnapshotDiagnostics()
			SetDiagnosticsEnabled(false)
		}
	})
	wg.Go(func() {
		for range 100 {
			if err := w.WriteMultiBuffer(buf.MergeBytes(nil, []byte{1})); err != nil && err != io.ErrClosedPipe {
				t.Errorf("write error = %v", err)
				return
			}
		}
	})
	wg.Go(func() {
		if err := w.Close(); err != nil {
			t.Errorf("close error = %v", err)
		}
	})
	wg.Go(w.Interrupt)
	wg.Wait()
	if err := w.WriteMultiBuffer(buf.MergeBytes(nil, []byte{1})); err != io.ErrClosedPipe {
		t.Fatalf("post-close write error = %v", err)
	}
}
