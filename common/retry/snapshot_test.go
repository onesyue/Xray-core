package retry_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/errors"
	. "github.com/xtls/xray-core/common/retry"
)

func TestSharedBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const workers = 16
		s := ExponentialBackoff(3, 1000)
		var wg sync.WaitGroup
		for i := range workers {
			wg.Go(func() {
				calls := 0
				method := func() error {
					calls++
					if calls < 3 {
						return errorTestOnly
					}
					return nil
				}
				var err error
				if i%2 == 0 {
					err = s.On(method)
				} else {
					err = s.OnContext(t.Context(), nil, method)
				}
				if err != nil {
					t.Errorf("重试失败：%v", err)
				}
			})
		}
		// Every call should have taken its own zero delay and reached the same wait.
		synctest.Wait()
		waiting, ok := Snapshot(s)
		if !ok || waiting != (Stats{Attempts: 2 * workers, Backoffs: 2 * workers, LastDelay: time.Second}) {
			t.Fatalf("退避期间的统计不符：%+v", waiting)
		}
		wg.Wait()
		done, _ := Snapshot(s)
		if done.Attempts != 3*workers || done.Backoffs != waiting.Backoffs || waiting.Attempts != 2*workers {
			t.Fatalf("重试前后的统计不符：%+v，%+v", waiting, done)
		}
	})
}

func TestSnapshotRetryBoundaries(t *testing.T) {
	if _, ok := Snapshot(nil); ok {
		t.Fatal("空策略不应提供统计")
	}
	for _, n := range []int{-1, 0} {
		s := Timed(n, 0)
		err := s.On(func() error { return nil })
		got, ok := Snapshot(s)
		if errors.Cause(err) != ErrRetryFailed || !ok || got != (Stats{}) {
			t.Fatalf("尝试次数为 %d 时结果异常：%+v，%v", n, got, err)
		}
	}

	s := Timed(2, 0)
	fail := func() error { return errorTestOnly }
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.OnContext(ctx, nil, fail); err != context.Canceled {
		t.Fatalf("取消结果异常：%v", err)
	}
	if err := s.OnContext(t.Context(), func(error) bool { return false }, fail); err != errorTestOnly {
		t.Fatalf("应直接返回原错误：%v", err)
	}
	if err := s.OnContext(t.Context(), nil, fail); errors.Cause(err) != ErrRetryFailed {
		t.Fatalf("重试耗尽结果异常：%v", err)
	}
	if got, _ := Snapshot(s); got != (Stats{Attempts: 3, Backoffs: 1}) {
		t.Fatalf("取消、拒绝或末次失败不应触发退避：%+v", got)
	}
}
