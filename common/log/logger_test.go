package log

import (
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/platform"
)

func TestFileLogger(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.log")
	creator, err := CreateFileLogWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		handler := NewLogger(creator)
		handler.Handle(&GeneralMessage{Severity: Severity_Info, Content: "test"})
		if err := handler.(io.Closer).Close(); err != nil {
			t.Fatal(err)
		}
	})
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(string(data), "[Info] test"+platform.LineSeparator()) {
		t.Error("missing log entry or wrong line ending")
	}
}

type testMessage string

func (m testMessage) String() string { return string(m) }

type testWriter struct {
	lines   []string
	onWrite func()
	onClose func()
}

func (w *testWriter) Write(s string) error {
	if w.onWrite != nil {
		w.onWrite()
	}
	w.lines = append(w.lines, s)
	return nil
}

func (w *testWriter) Close() error {
	if w.onClose != nil {
		w.onClose()
	}
	return nil
}

func TestLoggerBlockedWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started, resume := make(chan struct{}), make(chan struct{})
		opens, closes := 0, 0
		w := &testWriter{onClose: func() { closes++ }}
		w.onWrite = func() {
			close(started)
			<-resume
			w.onWrite = nil
		}
		h := NewLogger(func() Writer { opens++; return w })
		h.Handle(testMessage("first"))
		<-started

		// Fill the queue behind a blocked write. Neither producers nor Close
		// should wait for the writer. Overflow must still be dropped.
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				for range 16 {
					h.Handle(testMessage("queued"))
				}
			})
		}
		wg.Wait()
		h.Handle(testMessage("overflow"))
		for range 4 {
			wg.Go(func() { h.Handle(testMessage("racing")) })
			wg.Go(func() {
				if err := h.(io.Closer).Close(); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		close(resume)
		synctest.Wait()
		h.Handle(testMessage("late"))
		synctest.Wait()

		if opens != 1 || closes != 1 || len(w.lines) != 129 {
			t.Fatalf("opens = %d, closes = %d, lines = %d", opens, closes, len(w.lines))
		}
		for i, line := range w.lines {
			want := "queued"
			if i == 0 {
				want = "first"
			}
			if line != want+platform.LineSeparator() {
				t.Fatalf("unexpected line at index %d", i)
			}
		}
	})
}

func TestLoggerIdleHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var h Handler
		w := &testWriter{}
		w.onClose = func() {
			w.onClose = nil
			// Arrives after the worker decides to retire but before it exits.
			h.Handle(testMessage("next"))
		}
		h = NewLogger(func() Writer { return w })
		h.Handle(testMessage("first"))
		<-time.After(2*time.Minute + time.Second)
		synctest.Wait()
		if len(w.lines) != 2 || w.lines[1] != "next"+platform.LineSeparator() {
			t.Error("message stranded during idle writer shutdown")
		}
		if err := h.(io.Closer).Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLoggerUnavailableWriter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := NewLogger(nil)
		h.Handle(testMessage("ignored"))
		if err := h.(io.Closer).Close(); err != nil {
			t.Fatal(err)
		}
	})
	for _, tc := range []struct {
		name   string
		writer Writer
	}{
		{"nil", nil},
		{"typed nil", (*testWriter)(nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := &testWriter{}
				attempts := 0
				h := NewLogger(func() Writer {
					attempts++
					if attempts == 1 {
						return tc.writer
					}
					return w
				})
				h.Handle(testMessage("one"))
				synctest.Wait()
				if attempts != 1 {
					t.Fatal("retried without another message")
				}
				h.Handle(testMessage("two"))
				synctest.Wait()
				if err := h.(io.Closer).Close(); err != nil {
					t.Fatal(err)
				}
				if attempts != 2 || len(w.lines) != 2 || w.lines[0] != "one"+platform.LineSeparator() {
					t.Fatal("failed to resume queued messages")
				}
			})
		})
	}
}

func TestLoggerClosedBeforeUse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opened := false
		h := NewLogger(func() Writer {
			opened = true
			return nil
		})
		if err := h.(io.Closer).Close(); err != nil {
			t.Fatal(err)
		}
		h.Handle(testMessage("late"))
		synctest.Wait()
		if opened {
			t.Error("opened writer after close")
		}
	})
}

func TestFileLogWriterWriteError(t *testing.T) {
	creator, err := CreateFileLogWriter(filepath.Join(t.TempDir(), "closed.log"))
	if err != nil {
		t.Fatal(err)
	}
	w := creator()
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Write("test"); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("write to closed file returned %v", err)
	}
}

func BenchmarkConsoleLogWriter(b *testing.B) {
	w := &consoleLogWriter{logger: log.New(discardWriter{}, "", log.Ldate|log.Ltime|log.Lmicroseconds)}
	b.ReportAllocs()
	for b.Loop() {
		_ = w.Write("[Info] test\n")
	}
}

// Avoid log.Logger's special case for io.Discard.
type discardWriter struct{}

func (discardWriter) Write(p []byte) (int, error) { return len(p), nil }
