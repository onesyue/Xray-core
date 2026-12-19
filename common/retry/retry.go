package retry // import "github.com/xtls/xray-core/common/retry"

import (
	"context"
	"sync"
	"time"

	"github.com/xtls/xray-core/common/errors"
)

var ErrRetryFailed = errors.New("all retry attempts failed")

// Strategy is a way to retry on a specific function.
type Strategy interface {
	// On performs a retry on a specific function, until it doesn't return any error.
	On(func() error) error
}

// ContextStrategy extends Strategy with context-aware backoff and an optional
// predicate to stop immediately on deterministic errors.
type ContextStrategy interface {
	Strategy
	OnContext(ctx context.Context, shouldRetry func(error) bool, method func() error) error
}

type retryer struct {
	totalAttempt int
	delay        func(attempt int) uint32

	mu    sync.Mutex
	stats Stats
}

// Stats counts method calls and scheduled delays across all uses of a strategy.
// Backoffs includes zero delays and the final delay of an exhausted On call.
type Stats struct {
	Attempts  uint64
	Backoffs  uint64
	LastDelay time.Duration
}

// Snapshot returns a copy of the counters for Timed or ExponentialBackoff.
// Other Strategy implementations return false.
func Snapshot(s Strategy) (Stats, bool) {
	r, ok := s.(*retryer)
	if !ok || r == nil {
		return Stats{}, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stats, true
}

func (r *retryer) attempt(method func() error) error {
	r.mu.Lock()
	r.stats.Attempts++
	r.mu.Unlock()
	return method()
}

func (r *retryer) backoff(attempt int) time.Duration {
	delay := time.Duration(r.delay(attempt)) * time.Millisecond
	r.mu.Lock()
	r.stats.Backoffs++
	r.stats.LastDelay = delay
	r.mu.Unlock()
	return delay
}

// On implements Strategy.On.
func (r *retryer) On(method func() error) error {
	accumulatedError := make([]error, 0, r.totalAttempt)
	for attempt := range r.totalAttempt {
		err := r.attempt(method)
		if err == nil {
			return nil
		}
		numErrors := len(accumulatedError)
		if numErrors == 0 || err.Error() != accumulatedError[numErrors-1].Error() {
			accumulatedError = append(accumulatedError, err)
		}
		time.Sleep(r.backoff(attempt))
	}
	return errors.New(accumulatedError).Base(ErrRetryFailed)
}

// OnContext performs up to totalAttempt calls to method, aborting immediately
// without sleeping if ctx is done or shouldRetry(err) returns false.
func (r *retryer) OnContext(ctx context.Context, shouldRetry func(error) bool, method func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	accumulatedError := make([]error, 0, r.totalAttempt)
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for attempt := range r.totalAttempt {
		err := r.attempt(method)
		if err == nil {
			return nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if shouldRetry != nil && !shouldRetry(err) {
			return err
		}
		numErrors := len(accumulatedError)
		if numErrors == 0 || err.Error() != accumulatedError[numErrors-1].Error() {
			accumulatedError = append(accumulatedError, err)
		}
		if attempt+1 >= r.totalAttempt {
			break
		}
		delay := r.backoff(attempt)
		if delay <= 0 {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			continue
		}
		if timer == nil {
			timer = time.NewTimer(delay)
		} else {
			timer.Reset(delay)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
		}
	}
	return errors.New(accumulatedError).Base(ErrRetryFailed)
}

// Timed returns a retry strategy with fixed interval.
func Timed(attempts int, delay uint32) ContextStrategy {
	return &retryer{
		totalAttempt: max(0, attempts),
		delay: func(int) uint32 {
			return delay
		},
	}
}

func ExponentialBackoff(attempts int, delay uint32) ContextStrategy {
	return &retryer{
		totalAttempt: max(0, attempts),
		// Keep the original 0, delay, 2*delay, ... schedule local to each call.
		delay: func(attempt int) uint32 {
			return uint32(attempt) * delay
		},
	}
}
