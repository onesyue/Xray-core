package retry_test

import (
	"context"
	stderrors "errors"
	"testing"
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
