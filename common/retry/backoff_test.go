package retry

import (
	"context"
	"errors"
	"math"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	xerrors "github.com/xtls/xray-core/common/errors"
)

var transient = errors.New("transient")

func TestExponentialBackoffBounds(t *testing.T) {
	for _, tc := range []struct {
		name    string
		attempt int
		delay   uint32
		want    uint32
	}{
		{"immediate first retry", 0, math.MaxUint32, 0},
		{"zero delay", math.MaxInt, 0, 0},
		{"linear schedule", 3, 100, 300},
		{"below limit", 2, math.MaxUint32 / 2, math.MaxUint32 - 1},
		{"exact limit", 3, math.MaxUint32 / 3, math.MaxUint32},
		{"would wrap to zero", 2, 1 << 31, math.MaxUint32},
		{"would wrap to positive", 3, 1 << 31, math.MaxUint32},
		{"wide attempt", math.MaxInt/2 + 1, 4, math.MaxUint32},
		{"largest product", math.MaxInt, math.MaxUint32, math.MaxUint32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := ExponentialBackoff(math.MaxInt, tc.delay).(*retryer)
			if got := r.nextDelay(tc.attempt); got != tc.want {
				t.Fatalf("delay for attempt %d = %d ms, want %d ms", tc.attempt, got, tc.want)
			}
		})
	}
}

func TestSaturatedBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const base = 1 << 31
		s := ExponentialBackoff(4, base)
		start := time.Now()
		calls := 0
		err := s.On(func() error {
			calls++
			if calls == 4 {
				return nil
			}
			return transient
		})
		want := (base + math.MaxUint32) * time.Millisecond
		if err != nil || calls != 4 || time.Since(start) != want {
			t.Fatalf("On returned %v after %d calls and %v, want success after 4 calls and %v", err, calls, time.Since(start), want)
		}

		// The deadline falls inside the saturated wait before the fourth call.
		ctx, cancel := context.WithTimeout(context.Background(), (base+1)*time.Millisecond)
		defer cancel()
		calls = 0
		err = s.OnContext(ctx, nil, func() error {
			calls++
			return transient
		})
		if err != context.DeadlineExceeded || calls != 3 {
			t.Fatalf("OnContext returned %v after %d calls, want deadline after 3", err, calls)
		}
	})
}

func TestCancelInPredicate(t *testing.T) {
	for _, tc := range []struct {
		name     string
		attempts int
		retry    bool
	}{
		{"retry on last attempt", 1, true},
		{"retry before wait", 2, true},
		{"reject on last attempt", 1, false},
		{"reject before wait", 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			before := SnapshotDiagnostics()
			calls := 0
			err := Timed(tc.attempts, 10).OnContext(ctx, func(error) bool {
				cancel()
				return tc.retry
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
				t.Fatal("cancellation counted as a wait or exhaustion")
			}
		})
	}
}

type cancelOnFormat struct{ cancel context.CancelFunc }

func (e cancelOnFormat) Error() string {
	e.cancel()
	return "transient"
}

func TestCancelDuringErrorComparison(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		want := SnapshotDiagnostics()
		calls := 0
		err := ExponentialBackoff(3, 5000).OnContext(ctx, nil, func() error {
			calls++
			return cancelOnFormat{cancel}
		})
		want.Canceled++
		if err != context.Canceled || calls != 2 || SnapshotDiagnostics() != want {
			t.Fatalf("cancellation during comparison started a wait or retry, calls = %d, err = %v", calls, err)
		}
	})
}

func TestDeadlineDuringReusedBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const timeout = 15 * time.Millisecond
		start := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		want := SnapshotDiagnostics()
		calls := 0
		err := Timed(4, 10).OnContext(ctx, nil, func() error {
			calls++
			return transient
		})
		want.Canceled++
		want.BackoffWaits += 2
		if err != context.DeadlineExceeded || calls != 2 || time.Since(start) != timeout || SnapshotDiagnostics() != want {
			t.Fatalf("deadline during second wait, calls = %d, err = %v, elapsed = %v", calls, err, time.Since(start))
		}
	})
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
