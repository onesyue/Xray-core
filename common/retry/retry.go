package retry // import "github.com/xtls/xray-core/common/retry"

import (
	"context"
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
	initialDelay uint32
	delayStep    uint32
}

// Derive the delay from the call-local attempt so a strategy can be reused.
func (r *retryer) backoff(attempt int) time.Duration {
	return time.Duration(r.initialDelay+uint32(attempt)*r.delayStep) * time.Millisecond
}

// On implements Strategy.On.
func (r *retryer) On(method func() error) error {
	var accumulatedError []error
	for attempt := 0; attempt < r.totalAttempt; attempt++ {
		err := method()
		if err == nil {
			return nil
		}
		numErrors := len(accumulatedError)
		if numErrors == 0 || err.Error() != accumulatedError[numErrors-1].Error() {
			accumulatedError = append(accumulatedError, err)
		}
		// On historically waits even after the final failure.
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
	var accumulatedError []error
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for attempt := 0; attempt < r.totalAttempt; attempt++ {
		// Both the timer and Done can be ready when select resumes.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		err := method()
		if err == nil {
			return nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if shouldRetry != nil {
			retry := shouldRetry(err)
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			if !retry {
				return err
			}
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
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return errors.New(accumulatedError).Base(ErrRetryFailed)
}

// Timed returns a retry strategy with fixed interval.
func Timed(attempts int, delay uint32) ContextStrategy {
	return &retryer{totalAttempt: attempts, initialDelay: delay}
}

// ExponentialBackoff keeps the historical delay sequence 0, delay, 2*delay, ...
func ExponentialBackoff(attempts int, delay uint32) ContextStrategy {
	return &retryer{totalAttempt: attempts, delayStep: delay}
}
