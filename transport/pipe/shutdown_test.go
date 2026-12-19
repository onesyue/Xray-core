package pipe_test

import (
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/transport/pipe"
)

func TestConcurrentShutdown(t *testing.T) {
	r, w := pipe.New()
	b := buf.New()
	b.WriteString("data")
	if err := w.WriteMultiBuffer(buf.MultiBuffer{b}); err != nil {
		t.Fatal(err)
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		<-start
		if n := w.Len(); n != 0 && n != 4 {
			t.Errorf("buffered %d bytes, want 0 or 4", n)
		}
		mark := r.BufferWatermark()
		if mark.LimitBytes != -1 || mark.Full || (mark.Interrupted && (!mark.Closed || mark.BufferedBytes != 0)) {
			t.Errorf("inconsistent watermark during shutdown: %+v", mark)
		}
	})
	wg.Go(func() {
		<-start
		if err := w.Close(); err != nil {
			t.Error(err)
		}
	})
	wg.Go(func() {
		<-start
		r.Interrupt()
	})
	close(start)
	data, err := r.ReadMultiBuffer()
	wg.Wait()
	defer buf.ReleaseMulti(data)
	// Either the read took ownership or Interrupt discarded the entire buffer.
	if err == nil {
		if got := data.String(); got != "data" {
			t.Fatalf("read %q, want data", got)
		}
	} else if err != io.ErrClosedPipe || data != nil {
		t.Fatalf("read %v, %v, want no data and ErrClosedPipe", data, err)
	}
	if n := w.Len(); n != 0 {
		t.Fatalf("buffered %d bytes after shutdown", n)
	}
	more, terminal := r.ReadMultiBuffer()
	if more != nil || (terminal != io.EOF && terminal != io.ErrClosedPipe) {
		t.Fatalf("unexpected second read %v, %v", more, terminal)
	}
	if err != nil && terminal != err {
		t.Fatalf("terminal error changed from %v to %v", err, terminal)
	}
}

func TestShutdownWakesReaders(t *testing.T) {
	for _, tc := range []struct {
		name string
		want error
	}{
		{"close first", io.EOF},
		{"interrupt first", io.ErrClosedPipe},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r, w := pipe.New()
				results := make(chan error, 2)
				go func() {
					_, err := r.ReadMultiBuffer()
					results <- err
				}()
				go func() {
					_, err := r.ReadMultiBufferTimeout(time.Hour)
					results <- err
				}()
				synctest.Wait()
				if tc.want == io.ErrClosedPipe {
					r.Interrupt()
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
				w.Interrupt()
				for range 2 {
					if err := <-results; err != tc.want {
						t.Errorf("read error = %v, want %v", err, tc.want)
					}
				}
			})
		})
	}
}
