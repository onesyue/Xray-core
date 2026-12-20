package mux

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
)

// A single stalled write must not pin the frame loop indefinitely. Keep
// ordinary backpressure synchronous, with no extra queue or goroutine per frame.
const writeTimeout = 15 * time.Second

type boundedWriter struct {
	mu     sync.Mutex
	writer buf.Writer
	timer  *time.Timer
	closed atomic.Bool
	cancel context.CancelFunc // only a shared transport stall ends the worker
}

func (w *boundedWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed.Load() {
		buf.ReleaseMulti(mb)
		return io.ErrClosedPipe
	}

	if w.timer == nil {
		w.timer = time.AfterFunc(writeTimeout, w.timeout)
	} else {
		w.timer.Reset(writeTimeout)
	}
	err := w.writer.WriteMultiBuffer(mb)
	if !w.timer.Stop() {
		// The callback may still be starting. Retire this writer before
		// releasing the lock so no subsequent write can reuse its timer.
		w.Interrupt()
	}
	if w.closed.Load() {
		// Some interrupted writers return EOF. buf.Copy treats that as
		// success, which would leave the rest of the frame unread.
		return io.ErrClosedPipe
	}
	return err
}

func (w *boundedWriter) timeout() {
	if w.cancel != nil {
		w.cancel()
	}
	w.Interrupt()
}

// EndpointOverrideWriter forwards Close but hides the underlying Interrupt.
// A forced stop must not be turned into a potentially blocking flush.
func (w *boundedWriter) interruptTarget() buf.Writer {
	target := w.writer
	for {
		override, ok := target.(*buf.EndpointOverrideWriter)
		if !ok {
			return target
		}
		target = override.Writer
	}
}

func (w *boundedWriter) Interrupt() {
	if !w.closed.Swap(true) {
		_ = common.Interrupt(w.interruptTarget())
	}
}

func (w *boundedWriter) Close() error {
	if w.closed.Swap(true) {
		return nil
	}
	// BufferedWriter.Close flushes under its write lock. A concurrent
	// blocked write needs Interrupt instead, which bypasses that lock.
	if !w.mu.TryLock() {
		return common.Interrupt(w.interruptTarget())
	}
	w.mu.Unlock()
	// Even an idle writer may still have a final buffered flush to make.
	if target, ok := w.interruptTarget().(common.Interruptible); ok {
		timer := time.AfterFunc(writeTimeout, target.Interrupt)
		defer timer.Stop()
	}
	return common.Close(w.writer)
}
