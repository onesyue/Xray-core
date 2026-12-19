package retry_test

import (
	"context"
	"errors"
	"testing"

	"github.com/xtls/xray-core/common/retry"
)

func TestNoAttempts(t *testing.T) {
	never := func() error { t.Fatal("unexpected attempt"); return nil }
	for _, tc := range []struct {
		name     string
		strategy retry.ContextStrategy
	}{
		{"zero", retry.Timed(0, 1000)},
		{"negative", retry.ExponentialBackoff(-1, 1000)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.strategy.On(never); !errors.Is(err, retry.ErrRetryFailed) {
				t.Fatalf("On = %v", err)
			}
			if err := tc.strategy.OnContext(t.Context(), nil, never); !errors.Is(err, retry.ErrRetryFailed) {
				t.Fatalf("OnContext = %v", err)
			}
			if err := tc.strategy.On(nil); err != retry.ErrNilMethod {
				t.Fatalf("On(nil) = %v", err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if err := tc.strategy.OnContext(ctx, nil, nil); err != context.Canceled {
				t.Fatalf("canceled OnContext = %v", err)
			}
		})
	}
}

func TestCancellationDuringPredicate(t *testing.T) {
	for _, tc := range []struct {
		name     string
		attempts int
		allow    bool
	}{
		{"last attempt", 1, true},
		{"predicate rejects", 2, false},
		{"before immediate retry", 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			err := retry.Timed(tc.attempts, 0).OnContext(ctx, func(error) bool {
				cancel()
				return tc.allow
			}, func() error {
				calls++
				return errorTestOnly
			})
			if err != context.Canceled || calls != 1 {
				t.Fatalf("err = %v, calls = %d", err, calls)
			}
		})
	}
}

func TestSharedBackoffRuns(t *testing.T) {
	strategy := retry.ExponentialBackoff(2, 1)
	for _, name := range []string{"On", "OnContext"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			calls := 0
			method := func() error {
				calls++
				if calls == 1 {
					return errorTestOnly
				}
				return nil
			}
			var err error
			if name == "On" {
				err = strategy.On(method)
			} else {
				err = strategy.OnContext(t.Context(), nil, method)
			}
			if err != nil || calls != 2 {
				t.Fatalf("err = %v, calls = %d", err, calls)
			}
		})
	}
}

type privateFailure struct{}

func (privateFailure) Error() string { panic("diagnostics must not format errors") }

func TestSummarizeResults(t *testing.T) {
	exhausted := retry.Timed(0, 0).On(func() error { return nil })
	results := []error{
		nil, nil, nil, nil, nil,
		privateFailure{}, retry.ErrNilMethod, errorTestOnly, privateFailure{},
		context.DeadlineExceeded, context.DeadlineExceeded, context.DeadlineExceeded,
		context.Canceled, errors.Join(retry.ErrRetryFailed, context.Canceled),
		exhausted,
	}
	want := retry.ResultSummary{
		Succeeded: 5, Canceled: 2, DeadlineExceeded: 3, Exhausted: 1, OtherFailures: 4,
	}
	if got := retry.SummarizeResults(results); got != want {
		t.Fatalf("summary = %+v, want %+v", got, want)
	}
	if got := retry.SummarizeResults(nil); got != (retry.ResultSummary{}) {
		t.Fatalf("empty summary = %+v", got)
	}
}
