package encoding

import (
	"context"
	"sync"
	"sync/atomic"
)

// gRPC permits one concurrent sender and one receiver. CloseSend must also
// exclude Send, but cancellation must be able to interrupt a blocked Send.
type streamState struct {
	readMu, writeMu sync.Mutex
	closed          atomic.Bool
	once            sync.Once
	closeErr        error
	cancel          context.CancelFunc
}

func (s *streamState) close(stream any) error {
	s.once.Do(func() {
		s.closed.Store(true)
		if closer, ok := stream.(StreamCloser); ok {
			if !s.writeMu.TryLock() {
				if s.cancel != nil {
					s.cancel()
					s.cancel = nil
				}
				s.writeMu.Lock()
			}
			s.closeErr = closer.CloseSend()
			s.writeMu.Unlock()
		}
		if s.cancel != nil {
			s.cancel()
		}
	})
	return s.closeErr
}
