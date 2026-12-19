package retry_test

import (
	"context"
	stderrors "errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/errors"
	. "github.com/xtls/xray-core/common/retry"
)

func TestRetryBoundaries(t *testing.T) {
	for _, strategy := range []ContextStrategy{Timed(-1, 0), ExponentialBackoff(0, 0)} {
		if err := strategy.On(nil); err != ErrNilMethod {
			t.Fatalf("On(nil) = %v", err)
		}
		if err := strategy.OnContext(t.Context(), nil, nil); err != ErrNilMethod {
			t.Fatalf("OnContext(nil) = %v", err)
		}
		never := func() error { t.Fatal("unexpected attempt"); return nil }
		if err := strategy.On(never); errors.Cause(err) != ErrRetryFailed {
			t.Fatalf("On with no attempts = %v", err)
		}
		if err := strategy.OnContext(t.Context(), nil, never); errors.Cause(err) != ErrRetryFailed {
			t.Fatalf("OnContext with no attempts = %v", err)
		}
	}
}

func TestCancelInRetryPredicate(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := Timed(1, 0).OnContext(ctx, func(error) bool {
		cancel()
		return true
	}, func() error { return errorTestOnly })
	if err != context.Canceled {
		t.Fatalf("last predicate canceled, got %v", err)
	}
}

func TestSharedBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		strategy := ExponentialBackoff(3, 100)
		var wg sync.WaitGroup
		for i := range 16 {
			wg.Go(func() {
				calls := 0
				fn := func() error {
					calls++
					if calls == 3 {
						return nil
					}
					return errorTestOnly
				}
				start := time.Now()
				var err error
				if i%2 == 0 {
					err = strategy.On(fn)
				} else {
					err = strategy.OnContext(t.Context(), nil, fn)
				}
				if elapsed := time.Since(start); err != nil || elapsed != 100*time.Millisecond {
					t.Errorf("elapsed = %v, err = %v", elapsed, err)
				}
			})
		}
		wg.Wait()
	})
}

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
