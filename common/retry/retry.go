package retry // import "github.com/xtls/xray-core/common/retry"

import (
	"context"
	"math"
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
	nextDelay    func(int) uint32
}

// On implements Strategy.On.
func (r *retryer) On(method func() error) error {
	attempt := 0
	var accumulatedError []error
	for attempt < r.totalAttempt {
		err := method()
		if err == nil {
			return nil
		}
		numErrors := len(accumulatedError)
		if numErrors == 0 || err.Error() != accumulatedError[numErrors-1].Error() {
			accumulatedError = append(accumulatedError, err)
		}
		delay := r.nextDelay(attempt)
		if delay > 0 {
			diagnostics.waits.Add(1)
		}
		time.Sleep(time.Duration(delay) * time.Millisecond)
		attempt++
	}
	diagnostics.on.record(attempt)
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
		// A timer and cancellation may have become ready together.
		if err := ctx.Err(); err != nil {
			diagnostics.canceled.Add(1)
			return err
		}
		err := method()
		if err == nil {
			return nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			diagnostics.canceled.Add(1)
			return ctxErr
		}
		if shouldRetry != nil {
			retry := shouldRetry(err)
			// Cancellation takes precedence even when the predicate rejects.
			if ctxErr := ctx.Err(); ctxErr != nil {
				diagnostics.canceled.Add(1)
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
		delay := time.Duration(r.nextDelay(attempt)) * time.Millisecond
		if delay <= 0 {
			continue
		}
		// Comparing errors can run caller code. Don't start or count a wait
		// if it canceled the context.
		if ctx.Err() != nil {
			break
		}
		diagnostics.waits.Add(1)
		if timer == nil {
			timer = time.NewTimer(delay)
		} else {
			timer.Reset(delay)
		}
		select {
		case <-ctx.Done():
			diagnostics.canceled.Add(1)
			return ctx.Err()
		case <-timer.C:
		}
	}
	if err := ctx.Err(); err != nil {
		diagnostics.canceled.Add(1)
		return err
	}
	diagnostics.onContext.record(r.totalAttempt)
	return errors.New(accumulatedError).Base(ErrRetryFailed)
}

// Timed returns a retry strategy with fixed interval.
func Timed(attempts int, delay uint32) ContextStrategy {
	return &retryer{
		totalAttempt: attempts,
		nextDelay: func(int) uint32 {
			return delay
		},
	}
}

// ExponentialBackoff keeps the existing 0, delay, 2*delay, ... schedule,
// saturating at the largest representable millisecond delay.
func ExponentialBackoff(attempts int, delay uint32) ContextStrategy {
	return &retryer{
		totalAttempt: attempts,
		nextDelay: func(attempt int) uint32 {
			// Check before narrowing the attempt or multiplying it by delay.
			if delay != 0 && uint64(attempt) > uint64(math.MaxUint32/delay) {
				return math.MaxUint32
			}
			return uint32(attempt) * delay
		},
	}
}
