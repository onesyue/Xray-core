package retry_test

import (
	"context"
	stderrors "errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	. "github.com/xtls/xray-core/common/retry"
)

func TestOnContextStopsImmediatelyWhenContextAlreadyCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	calls := 0
	start := time.Now()
	err := ExponentialBackoff(5, 500).OnContext(ctx, nil, func() error {
		calls++
		return stderrors.New("should not run")
	})
	if !stderrors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if calls != 0 {
		t.Fatalf("calls = %d, want 0", calls)
	}
	if elapsed := time.Since(start); elapsed >= 50*time.Millisecond {
		t.Fatalf("canceled context took %v, want <50ms", elapsed)
	}
}

func TestOnContextWakesDuringBackoffOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	calls := 0
	start := time.Now()
	go func() {
		time.Sleep(15 * time.Millisecond)
		cancel()
	}()

	err := Timed(5, 5000).OnContext(ctx, nil, func() error {
		calls++
		return stderrors.New("transient failure")
	})
	if !stderrors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if calls != 1 {
		t.Fatalf("calls = %d, want 1", calls)
	}
	if elapsed := time.Since(start); elapsed >= 250*time.Millisecond {
		t.Fatalf("backoff cancel took %v, want <250ms (was 5000ms uncancelable)", elapsed)
	}
}

func TestOnContextStopsImmediatelyWhenPredicateRejects(t *testing.T) {
	permErr := stderrors.New("permanent failure")
	calls := 0
	start := time.Now()
	err := ExponentialBackoff(5, 500).OnContext(context.Background(), func(err error) bool {
		return !stderrors.Is(err, permErr)
	}, func() error {
		calls++
		return permErr
	})
	if !stderrors.Is(err, permErr) {
		t.Fatalf("err = %v, want permErr", err)
	}
	if calls != 1 {
		t.Fatalf("calls = %d, want 1", calls)
	}
	if elapsed := time.Since(start); elapsed >= 50*time.Millisecond {
		t.Fatalf("deterministic failure took %v, want <50ms", elapsed)
	}
}

func TestOnContextRetriesTransientErrorsAndSucceeds(t *testing.T) {
	calls := 0
	err := ExponentialBackoff(5, 5).OnContext(context.Background(), func(error) bool {
		return true
	}, func() error {
		calls++
		if calls < 3 {
			return stderrors.New("temporary hiccup")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("unexpected err = %v", err)
	}
	if calls != 3 {
		t.Fatalf("calls = %d, want 3", calls)
	}
}

func TestSharedBackoffStartsOverPerCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		strategy := ExponentialBackoff(4, 10)
		var wg sync.WaitGroup
		for i := range 8 {
			wg.Go(func() {
				calls := 0
				method := func() error {
					calls++
					if calls < 3 {
						return errorTestOnly
					}
					return nil
				}
				start := time.Now()
				var err error
				if i%2 == 0 {
					err = strategy.On(method)
				} else {
					err = strategy.OnContext(context.Background(), nil, method)
				}
				if elapsed := time.Since(start); err != nil || calls != 3 || elapsed != 10*time.Millisecond {
					t.Errorf("calls = %d, delay = %v, err = %v", calls, elapsed, err)
				}
			})
		}
		wg.Wait()
	})
}

func TestCancellationDuringRetryDecision(t *testing.T) {
	for _, attempts := range []int{1, 2} {
		ctx, cancel := context.WithCancel(context.Background())
		calls := 0
		err := Timed(attempts, 0).OnContext(ctx, func(error) bool {
			cancel()
			return true
		}, func() error {
			calls++
			return errorTestOnly
		})
		cancel()
		if err != context.Canceled || calls != 1 {
			t.Fatalf("attempts = %d, err = %v, calls = %d", attempts, err, calls)
		}
	}
}

func TestNonPositiveAttempts(t *testing.T) {
	for _, attempts := range []int{0, -1} {
		strategy := Timed(attempts, 0)
		method := func() error {
			t.Fatal("unexpected attempt")
			return nil
		}
		if !stderrors.Is(strategy.On(method), ErrRetryFailed) || !stderrors.Is(strategy.OnContext(context.Background(), nil, method), ErrRetryFailed) {
			t.Fatalf("attempts = %d, expected retry failure", attempts)
		}
	}
}

func TestBackoffDiagnostics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events []BackoffEvent
		report := func(e BackoffEvent) { events = append(events, e) }
		fail := func() error { return errorTestOnly }
		err := ExponentialBackoffWithDiagnostics(3, 7, report).OnContext(context.Background(), nil, fail)
		if !stderrors.Is(err, ErrRetryFailed) || len(events) != 2 {
			t.Fatalf("events = %v, err = %v", events, err)
		}
		for i, e := range events {
			if e.Attempt != i+1 || e.Delay != time.Duration(i)*7*time.Millisecond || e.Err != errorTestOnly {
				t.Fatalf("unexpected event %+v", e)
			}
		}
		events = nil
		strategy := TimedWithDiagnostics(2, 5, report)
		if err := strategy.On(fail); !stderrors.Is(err, ErrRetryFailed) || len(events) != 1 || events[0].Delay != 5*time.Millisecond {
			t.Fatalf("events = %v, err = %v", events, err)
		}
		events = nil
		err = strategy.OnContext(context.Background(), func(error) bool { return false }, fail)
		if err != errorTestOnly || len(events) != 0 {
			t.Fatalf("permanent failure reported a retry: %v, err = %v", events, err)
		}
	})
}

func TestBackoffDiagnosticsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	strategy := TimedWithDiagnostics(3, 1000, func(BackoffEvent) { cancel() })
	err := strategy.OnContext(ctx, nil, func() error {
		calls++
		return errorTestOnly
	})
	if err != context.Canceled || calls != 1 {
		t.Fatalf("err = %v, calls = %d", err, calls)
	}
}

func TestNilBackoffDiagnosticsAllocations(t *testing.T) {
	strategy := TimedWithDiagnostics(2, 0, nil)
	success := func() error { return nil }
	if n := testing.AllocsPerRun(100, func() { _ = strategy.OnContext(context.Background(), nil, success) }); n != 0 {
		t.Fatalf("successful call allocated %v times", n)
	}
	allocs := func(s ContextStrategy) float64 {
		return testing.AllocsPerRun(100, func() {
			calls := 0
			_ = s.On(func() error {
				calls++
				if calls == 1 {
					return errorTestOnly
				}
				return nil
			})
		})
	}
	if base, disabled := allocs(Timed(2, 0)), allocs(strategy); disabled > base {
		t.Fatalf("nil diagnostics allocated %v times, base %v", disabled, base)
	}
}
