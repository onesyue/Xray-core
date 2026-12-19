package dispatcher

import (
	"io"
	"sync"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
)

type readResult struct {
	mb  buf.MultiBuffer
	err error
}

// linkReader preserves the mux controls and accounting of TimeoutWrapperReader.
// A single consumer can resume a timed-out read. Interrupt may run concurrently.
type linkReader struct {
	*buf.TimeoutWrapperReader
	mu          sync.Mutex
	pending     chan readResult
	interrupted bool
}

func (r *linkReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	return r.read(false, 0)
}

func (r *linkReader) ReadMultiBufferTimeout(timeout time.Duration) (buf.MultiBuffer, error) {
	return r.read(true, timeout)
}

func (r *linkReader) read(timed bool, timeout time.Duration) (buf.MultiBuffer, error) {
	r.mu.Lock()
	if r.interrupted {
		r.mu.Unlock()
		return nil, io.ErrClosedPipe
	}
	if r.pending == nil {
		if !timed {
			r.mu.Unlock()
			return r.TimeoutWrapperReader.ReadMultiBuffer()
		}
		// One result fits even when the consumer has already timed out.
		r.pending = make(chan readResult, 1)
		go r.readOnce()
	}
	pending := r.pending
	r.mu.Unlock()

	var deadline <-chan time.Time
	if timed {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		deadline = timer.C
	}
	select {
	case result, ok := <-pending:
		if !ok {
			return nil, io.ErrClosedPipe
		}
		r.mu.Lock()
		r.pending = nil
		r.mu.Unlock()
		if r.Counter != nil {
			r.Counter.Add(int64(result.mb.Len()))
		}
		return result.mb, result.err
	case <-deadline:
		return nil, nil
	}
}

func (r *linkReader) readOnce() {
	mb, err := r.Reader.ReadMultiBuffer()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.interrupted {
		buf.ReleaseMulti(mb)
		return
	}
	r.pending <- readResult{mb, err}
}

func (r *linkReader) Interrupt() {
	r.mu.Lock()
	if r.interrupted {
		r.mu.Unlock()
		return
	}
	r.interrupted = true
	if r.pending != nil {
		close(r.pending)
		if result, ok := <-r.pending; ok {
			buf.ReleaseMulti(result.mb)
		}
		r.pending = nil
	}
	r.mu.Unlock()
	common.Interrupt(r.Reader)
}
