package retry

import (
	"context"
	"errors"
	"sync"
)

// Snapshot is a copy of the totals for one diagnostic strategy.
type Snapshot struct {
	Attempts      uint64 // Calls started, including calls still running.
	Failures      uint64 // Attempts that returned a non-nil error.
	Cancellations uint64 // Runs stopped by the context, including before the first call.
}

// DiagnosticStrategy observes a strategy without changing its retry policy.
// The underlying strategy must support concurrent use if shared by callers.
type DiagnosticStrategy struct {
	strategy ContextStrategy
	mu       sync.Mutex
	totals   Snapshot
}

var errNilStrategy = errors.New("nil retry strategy")

// WithDiagnostics opts into counters for calls made through the returned wrapper.
func WithDiagnostics(strategy ContextStrategy) *DiagnosticStrategy {
	return &DiagnosticStrategy{strategy: strategy}
}

// Snapshot returns a consistent copy, including during an attempt.
func (s *DiagnosticStrategy) Snapshot() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.totals
}

func (s *DiagnosticStrategy) count(method func() error) func() error {
	if method == nil {
		return nil
	}
	return func() error {
		s.mu.Lock()
		s.totals.Attempts++
		s.mu.Unlock()

		err := method()
		if err != nil {
			s.mu.Lock()
			s.totals.Failures++
			s.mu.Unlock()
		}
		return err
	}
}

// On implements Strategy.On.
func (s *DiagnosticStrategy) On(method func() error) error {
	if s.strategy == nil {
		return errNilStrategy
	}
	return s.strategy.On(s.count(method))
}

// OnContext implements ContextStrategy.OnContext.
func (s *DiagnosticStrategy) OnContext(ctx context.Context, shouldRetry func(error) bool, method func() error) error {
	if s.strategy == nil {
		return errNilStrategy
	}
	err := s.strategy.OnContext(ctx, shouldRetry, s.count(method))
	if err != nil && ctx != nil && err == ctx.Err() {
		s.mu.Lock()
		s.totals.Cancellations++
		s.mu.Unlock()
	}
	return err
}
