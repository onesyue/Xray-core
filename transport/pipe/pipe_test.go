package pipe_test

import (
	"errors"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"golang.org/x/sync/errgroup"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	. "github.com/xtls/xray-core/transport/pipe"
)

func TestPipeReadWrite(t *testing.T) {
	pReader, pWriter := New(WithSizeLimit(1024))

	b := buf.New()
	b.WriteString("abcd")
	common.Must(pWriter.WriteMultiBuffer(buf.MultiBuffer{b}))

	b2 := buf.New()
	b2.WriteString("efg")
	common.Must(pWriter.WriteMultiBuffer(buf.MultiBuffer{b2}))

	rb, err := pReader.ReadMultiBuffer()
	common.Must(err)
	if r := cmp.Diff(rb.String(), "abcdefg"); r != "" {
		t.Error(r)
	}
}

func TestPipeInterrupt(t *testing.T) {
	pReader, pWriter := New(WithSizeLimit(1024))
	payload := []byte{'a', 'b', 'c', 'd'}
	b := buf.New()
	b.Write(payload)
	common.Must(pWriter.WriteMultiBuffer(buf.MultiBuffer{b}))
	pWriter.Interrupt()

	rb, err := pReader.ReadMultiBuffer()
	if err != io.ErrClosedPipe {
		t.Fatal("expect io.ErrClosePipe, but got ", err)
	}
	if !rb.IsEmpty() {
		t.Fatal("expect empty buffer, but got ", rb.Len())
	}
}

func TestPipeClose(t *testing.T) {
	pReader, pWriter := New(WithSizeLimit(1024))
	payload := []byte{'a', 'b', 'c', 'd'}
	b := buf.New()
	common.Must2(b.Write(payload))
	common.Must(pWriter.WriteMultiBuffer(buf.MultiBuffer{b}))
	common.Must(pWriter.Close())

	rb, err := pReader.ReadMultiBuffer()
	common.Must(err)
	if rb.String() != string(payload) {
		t.Fatal("expect content ", string(payload), " but actually ", rb.String())
	}

	rb, err = pReader.ReadMultiBuffer()
	if err != io.EOF {
		t.Fatal("expected EOF, but got ", err)
	}
	if !rb.IsEmpty() {
		t.Fatal("expect empty buffer, but got ", rb.String())
	}
}

func TestPipeLimitZero(t *testing.T) {
	pReader, pWriter := New(WithSizeLimit(0))
	bb := buf.New()
	common.Must2(bb.Write([]byte{'a', 'b'}))
	common.Must(pWriter.WriteMultiBuffer(buf.MultiBuffer{bb}))

	var errg errgroup.Group
	errg.Go(func() error {
		b := buf.New()
		b.Write([]byte{'c', 'd'})
		return pWriter.WriteMultiBuffer(buf.MultiBuffer{b})
	})
	errg.Go(func() error {
		time.Sleep(time.Second)

		var container buf.MultiBufferContainer
		if err := buf.Copy(pReader, &container); err != nil {
			return err
		}

		if r := cmp.Diff(container.String(), "abcd"); r != "" {
			return errors.New(r)
		}
		return nil
	})
	errg.Go(func() error {
		time.Sleep(time.Second * 2)
		return pWriter.Close()
	})
	if err := errg.Wait(); err != nil {
		t.Error(err)
	}
}

func TestPipeWriteMultiThread(t *testing.T) {
	pReader, pWriter := New(WithSizeLimit(0))

	var errg errgroup.Group
	for i := 0; i < 10; i++ {
		errg.Go(func() error {
			b := buf.New()
			b.WriteString("abcd")
			return pWriter.WriteMultiBuffer(buf.MultiBuffer{b})
		})
	}
	time.Sleep(time.Millisecond * 100)
	pWriter.Close()
	errg.Wait()

	b, err := pReader.ReadMultiBuffer()
	common.Must(err)
	if r := cmp.Diff(b[0].Bytes(), []byte{'a', 'b', 'c', 'd'}); r != "" {
		t.Error(r)
	}
}

func TestPipeShutdownUnblocksWaiters(t *testing.T) {
	for _, tt := range []struct {
		name string
		stop func(*Writer)
		want error
	}{
		{"close", func(w *Writer) { common.Must(w.Close()) }, io.EOF},
		{"interrupt", (*Writer).Interrupt, io.ErrClosedPipe},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r, w := New()
				go func() {
					if _, err := r.ReadMultiBuffer(); err != tt.want {
						t.Errorf("read returned %v, want %v", err, tt.want)
					}
				}()
				go func() {
					if _, err := r.ReadMultiBufferTimeout(time.Hour); err != tt.want {
						t.Errorf("timed read returned %v, want %v", err, tt.want)
					}
				}()

				full, blocked := New(WithSizeLimit(0))
				common.Must(blocked.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("a"))}))
				go func() {
					err := blocked.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("b"))})
					if err != io.ErrClosedPipe {
						t.Errorf("blocked write returned %v", err)
					}
				}()
				full.ReturnAnError(io.EOF)
				go full.ReturnAnError(io.ErrUnexpectedEOF)

				synctest.Wait()
				tt.stop(w)
				tt.stop(blocked)
				synctest.Wait()
				if err := full.Recover(); err != io.EOF {
					t.Errorf("pending error = %v, want EOF", err)
				}
				synctest.Wait()
				if err := full.Recover(); err != nil {
					t.Errorf("blocked sender queued %v after shutdown", err)
				}
				full.ReturnAnError(io.ErrUnexpectedEOF)
				if err := full.Recover(); err != io.ErrUnexpectedEOF {
					t.Errorf("lost recoverable error after shutdown: %v", err)
				}
				full.Interrupt()
			})
		})
	}
}

func TestPipeConcurrentShutdown(t *testing.T) {
	r, w := New()
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("x"))}); err != nil && err != io.ErrClosedPipe {
			t.Errorf("write returned %v", err)
		}
	})
	wg.Go(func() {
		data, err := r.ReadMultiBuffer()
		defer buf.ReleaseMulti(data)
		if err == nil && data.String() != "x" || err != nil && err != io.EOF && err != io.ErrClosedPipe {
			t.Errorf("read returned %q, %v", data.String(), err)
		}
	})
	wg.Go(func() {
		if n := w.Len(); n < 0 || n > 1 {
			t.Errorf("length = %d", n)
		}
		if s := r.Snapshot(); s.Interrupted && (!s.Closed || s.BufferedBytes != 0) {
			t.Errorf("inconsistent snapshot: %+v", s)
		}
	})
	wg.Go(func() { common.Must(w.Close()) })
	wg.Go(r.Interrupt)
	wg.Wait()
	if n := w.Len(); n != 0 {
		t.Errorf("remaining length = %d", n)
	}
}

func TestInterfaces(t *testing.T) {
	_ = buf.Reader(new(Reader))
	_ = buf.TimeoutReader(new(Reader))

	_ = common.Interruptible(new(Reader))
	_ = common.Interruptible(new(Writer))
	_ = common.Closable(new(Writer))
}

func BenchmarkPipeReadWrite(b *testing.B) {
	reader, writer := New(WithoutSizeLimit())
	a := buf.New()
	a.Extend(buf.Size)
	c := buf.MultiBuffer{a}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		common.Must(writer.WriteMultiBuffer(c))
		d, err := reader.ReadMultiBuffer()
		common.Must(err)
		c = d
	}
}
