package task_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/xtls/xray-core/common"
	. "github.com/xtls/xray-core/common/task"
)

func TestTaskNilCallbacks(t *testing.T) {
	ok := func() error { return nil }
	if OnSuccess(nil, ok)() != ErrNilCallback || OnSuccess(ok, nil)() != ErrNilCallback {
		t.Fatal("OnSuccess accepted nil callback")
	}
	if ParallelForN(1, nil) != ErrNilCallback {
		t.Fatal("ParallelForN accepted nil callback")
	}
	var called atomic.Bool
	if err := Run(t.Context(), func() error { called.Store(true); return nil }, nil); err != ErrNilCallback || called.Load() {
		t.Fatalf("invalid group started or returned %v", err)
	}
	var nilContext context.Context
	if err := Run(nilContext, ok); err != nil {
		t.Fatalf("nil context = %v", err)
	}
}

func TestRunCancellationBoundaries(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := Run(ctx, func() error { cancel(); return nil }); err != context.Canceled {
		t.Fatalf("cancel on last success = %v", err)
	}
	var called atomic.Bool
	if err := Run(ctx, func() error { called.Store(true); return nil }); err != context.Canceled || called.Load() {
		t.Fatalf("pre-canceled group started or returned %v", err)
	}
}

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
