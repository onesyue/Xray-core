package retry // import "github.com/xtls/xray-core/common/retry"

import (
	"context"
	stderrors "errors"
	"time"

	"github.com/xtls/xray-core/common/errors"
)

var ErrRetryFailed = errors.New("all retry attempts failed")
var ErrNilMethod = errors.New("nil retry method")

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
}

// On implements Strategy.On.
func (r *retryer) On(method func() error) error {
	if method == nil {
		return ErrNilMethod
	}
	attempt := 0
	accumulatedError := make([]error, 0, r.totalAttempt)
	for attempt < r.totalAttempt {
		err := method()
		if err == nil {
			return nil
		}
		numErrors := len(accumulatedError)
		if numErrors == 0 || err.Error() != accumulatedError[numErrors-1].Error() {
			accumulatedError = append(accumulatedError, err)
		}
		delay := r.delay(attempt)
		time.Sleep(time.Duration(delay) * time.Millisecond)
		attempt++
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
	if method == nil {
		return ErrNilMethod
	}
	accumulatedError := make([]error, 0, r.totalAttempt)
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for attempt := 0; attempt < r.totalAttempt; attempt++ {
		// Cancellation can race a ready timer or a zero-delay retry.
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
		delay := time.Duration(r.delay(attempt)) * time.Millisecond
		if delay == 0 {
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
	return errors.New(accumulatedError).Base(ErrRetryFailed)
}

// Timed returns a retry strategy with fixed interval.
func Timed(attempts int, delay uint32) ContextStrategy {
	return &retryer{
		totalAttempt: max(attempts, 0),
		delay: func(int) uint32 {
			return delay
		},
	}
}

func ExponentialBackoff(attempts int, delay uint32) ContextStrategy {
	return &retryer{
		totalAttempt: max(attempts, 0),
		delay: func(attempt int) uint32 {
			// Keep the original 0, delay, 2*delay, ... sequence per call.
			return uint32(attempt) * delay
		},
	}
}

// ResultSummary counts one outcome per completed retry run.
type ResultSummary struct {
	Succeeded        int
	Canceled         int
	DeadlineExceeded int
	Exhausted        int
	OtherFailures    int
}

// SummarizeResults classifies each On or OnContext result once, without
// formatting or retaining errors. Context errors take priority over exhaustion.
func SummarizeResults(results []error) ResultSummary {
	var summary ResultSummary
	for _, err := range results {
		switch {
		case err == nil:
			summary.Succeeded++
		case stderrors.Is(err, context.Canceled):
			summary.Canceled++
		case stderrors.Is(err, context.DeadlineExceeded):
			summary.DeadlineExceeded++
		case stderrors.Is(err, ErrRetryFailed):
			summary.Exhausted++
		default:
			summary.OtherFailures++
		}
	}
	return summary
}
