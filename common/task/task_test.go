package task_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/xtls/xray-core/common"
	. "github.com/xtls/xray-core/common/task"
)

func TestExecuteParallel(t *testing.T) {
	err := Run(context.Background(),
		func() error {
			time.Sleep(time.Millisecond * 200)
			return errors.New("test")
		}, func() error {
			time.Sleep(time.Millisecond * 500)
			return errors.New("test2")
		})

	if r := cmp.Diff(err.Error(), "test"); r != "" {
		t.Error(r)
	}
}

func TestExecuteParallelContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	err := Run(ctx, func() error {
		time.Sleep(time.Millisecond * 2000)
		return errors.New("test")
	}, func() error {
		time.Sleep(time.Millisecond * 5000)
		return errors.New("test2")
	}, func() error {
		cancel()
		return nil
	})

	errStr := err.Error()
	if !strings.Contains(errStr, "canceled") {
		t.Error("expected error string to contain 'canceled', but actually not: ", errStr)
	}
}

func TestRunPreflight(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, stop := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer stop()
	for _, tc := range []struct {
		name string
		ctx  context.Context
		want error
	}{
		{"canceled", canceled, context.Canceled},
		{"expired", expired, context.DeadlineExceeded},
		{"nil callback", t.Context(), ErrNilCallback},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int32
				work := func() error { calls.Add(1); return nil }
				tasks := []func() error{work, work}
				if tc.want == ErrNilCallback {
					tasks[1] = nil
				}
				err := Run(tc.ctx, tasks...)
				synctest.Wait()
				if err != tc.want || calls.Load() != 0 {
					t.Fatalf("Run returned %v and made %d calls, want %v and no calls", err, calls.Load(), tc.want)
				}
			})
		})
	}
	if err := Run(canceled); err != nil {
		t.Fatalf("empty Run returned %v", err)
	}
}

func TestRunLateResults(t *testing.T) {
	first := errors.New("first")
	for _, tc := range []struct {
		name string
		want error
	}{
		{"cancel", context.Canceled},
		{"first error", first},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				release := make(chan struct{})
				started := make(chan struct{}, 16)
				var tasks []func() error
				for i := range cap(started) {
					tasks = append(tasks, func() error {
						started <- struct{}{}
						<-release
						if i%2 == 0 {
							return errors.New("late error")
						}
						return nil
					})
				}
				tasks = append(tasks, func() error {
					for range cap(started) {
						<-started
					}
					if tc.want == context.Canceled {
						cancel()
						return nil
					}
					return first
				})
				err := Run(ctx, tasks...)
				// Run has no receiver left. Every late sender must still exit.
				close(release)
				if err != tc.want {
					t.Fatalf("Run returned %v, want %v", err, tc.want)
				}
			})
		})
	}
}

func TestRunCancelOnLastSuccess(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	err := Run(ctx, func() error {
		cancel()
		return nil
	})
	if err != context.Canceled {
		t.Fatalf("Run returned %v, want context.Canceled", err)
	}
}

func BenchmarkExecuteOne(b *testing.B) {
	noop := func() error {
		return nil
	}
	for i := 0; i < b.N; i++ {
		common.Must(Run(context.Background(), noop))
	}
}

func BenchmarkExecuteTwo(b *testing.B) {
	noop := func() error {
		return nil
	}
	for i := 0; i < b.N; i++ {
		common.Must(Run(context.Background(), noop, noop))
	}
}
