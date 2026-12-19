package retry_test

import (
	"context"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/retry"
)

func TestRetrySnapshot(t *testing.T) {
	s := retry.WithDiagnostics(retry.Timed(2, 0))
	if err := s.On(nil); err != retry.ErrNilMethod {
		t.Fatalf("nil callback = %v", err)
	}
	calls := 0
	err := s.On(func() error {
		calls++
		if calls == 1 {
			return errorTestOnly
		}
		if got := s.Snapshot(); got != (retry.Snapshot{Attempts: 2, Failures: 1}) {
			t.Errorf("in progress = %+v", got)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := s.OnContext(ctx, nil, func() error {
		cancel()
		return errorTestOnly
	}); err != context.Canceled {
		t.Fatalf("cancel during attempt = %v", err)
	}
	if err := s.OnContext(ctx, nil, func() error { return nil }); err != context.Canceled {
		t.Fatalf("cancel before first attempt = %v", err)
	}
	got := s.Snapshot()
	want := retry.Snapshot{Attempts: 3, Failures: 2, Cancellations: 2}
	if got != want {
		t.Fatalf("snapshot = %+v, want %+v", got, want)
	}
	got.Attempts = 0
	if s.Snapshot() != want {
		t.Fatal("editing a copy changed the counters")
	}
}

func TestConcurrentRetrySnapshot(t *testing.T) {
	s := retry.WithDiagnostics(retry.ExponentialBackoff(2, 0))
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			err := s.OnContext(t.Context(), nil, func() error {
				if got := s.Snapshot(); got.Failures >= got.Attempts {
					t.Errorf("inconsistent counters: %+v", got)
				}
				return errorTestOnly
			})
			if err == nil {
				t.Error("expected exhausted retries")
			}
		})
	}
	wg.Wait()
	if got := s.Snapshot(); got != (retry.Snapshot{Attempts: 64, Failures: 64}) {
		t.Fatalf("snapshot = %+v", got)
	}
}
