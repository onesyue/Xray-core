package retry

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	xerrors "github.com/xtls/xray-core/common/errors"
)

var transient = errors.New("transient")

func TestCancelInPredicate(t *testing.T) {
	for _, attempts := range []int{1, 2} {
		ctx, cancel := context.WithCancel(context.Background())
		before := SnapshotDiagnostics()
		calls := 0
		err := Timed(attempts, 10).OnContext(ctx, func(error) bool {
			cancel()
			return true
		}, func() error {
			calls++
			return transient
		})
		cancel()
		if err != context.Canceled || calls != 1 {
			t.Fatal("predicate cancellation ignored")
		}
		before.Canceled++
		if SnapshotDiagnostics() != before {
			t.Fatalf("cancellation counted as a wait or exhaustion at budget %d", attempts)
		}
	}
}

func TestBackoffReuse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		strategy := ExponentialBackoff(3, 5)
		for range 2 {
			start := time.Now()
			calls := 0
			err := strategy.OnContext(context.Background(), nil, func() error {
				calls++
				if calls == 3 {
					return nil
				}
				return transient
			})
			if err != nil || calls != 3 || time.Since(start) != 5*time.Millisecond {
				t.Fatal("strategy reused a previous call's delays")
			}
		}
	})
}

func TestRetryDiagnostics(t *testing.T) {
	want := SnapshotDiagnostics()
	for _, tc := range []struct{ attempts, bucket int }{
		{-1, 0},
		{0, 0},
		{1, 1},
		{2, 2},
		{3, 2},
		{4, 3},
		{7, 3},
		{8, 4},
		{15, 4},
		{16, 5},
		{32, 5},
	} {
		s := Timed(tc.attempts, 0)
		calls := 0
		fail := func() error { calls++; return transient }
		if xerrors.Cause(s.On(fail)) != ErrRetryFailed || xerrors.Cause(s.OnContext(context.Background(), nil, fail)) != ErrRetryFailed || calls != 2*max(0, tc.attempts) {
			t.Fatalf("unexpected failure at %d attempts", tc.attempts)
		}
		want.OnExhaustions[tc.bucket]++
		want.OnContextExhaustions[tc.bucket]++
		if SnapshotDiagnostics() != want {
			t.Fatalf("wrong exhaustion bucket at %d attempts", tc.attempts)
		}
	}
	s := Timed(2, 0)
	if s.On(func() error { return nil }) != nil || s.OnContext(context.Background(), func(error) bool { return false }, func() error { return transient }) != transient {
		t.Fatal("success or predicate result changed")
	}
	if SnapshotDiagnostics() != want {
		t.Fatal("success or rejected retry counted")
	}
}

func TestCancelBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		want := SnapshotDiagnostics()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		calls := 0
		go func() {
			done <- Timed(2, 10).OnContext(ctx, nil, func() error {
				calls++
				return transient
			})
		}()
		synctest.Wait()
		cancel()
		want.BackoffWaits++
		want.Canceled++
		if err := <-done; err != context.Canceled || calls != 1 || SnapshotDiagnostics() != want {
			t.Fatal("canceled wait started another attempt or counted exhaustion")
		}
	})
}

func TestConcurrentRetrySnapshots(t *testing.T) {
	s := ExponentialBackoff(2, 0)
	want := SnapshotDiagnostics()
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			_ = s.OnContext(context.Background(), nil, func() error { return transient })
			_ = SnapshotDiagnostics()
		})
	}
	wg.Wait()
	want.OnContextExhaustions[2] += 16
	if SnapshotDiagnostics() != want {
		t.Fatal("concurrent exhaustions lost")
	}
}
