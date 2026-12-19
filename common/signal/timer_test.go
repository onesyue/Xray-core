package signal_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	. "github.com/xtls/xray-core/common/signal"
)

func TestActivityTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		timer := CancelAfterInactivity(ctx, cancel, time.Second)
		if got := timer.Snapshot(); got != (ActivityTimerStats{Timeout: time.Second, Active: true}) {
			t.Fatalf("初始状态异常：%+v", got)
		}
		timer.Update()
		before := timer.Snapshot()
		if !before.Updated || !timer.Snapshot().Updated {
			t.Fatal("读取状态不应消费活动标记")
		}
		time.Sleep(1500 * time.Millisecond)
		if ctx.Err() != nil || timer.Snapshot().Updated {
			t.Fatal("活动标记应使计时器再等待一个周期")
		}
		time.Sleep(time.Second)
		if ctx.Err() != context.Canceled || timer.Snapshot().Active {
			t.Fatal("空闲期结束后应取消并停止检查")
		}
	})
}

func TestActivityTimerUpdate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		work, stop := context.WithCancel(t.Context())
		defer stop()
		timer := CancelAfterInactivity(ctx, stop, 10*time.Second)
		cancel()
		timer.Update()
		timer.SetTimeout(time.Second)
		time.Sleep(500 * time.Millisecond)
		if work.Err() != nil || timer.Snapshot().Updated {
			t.Fatal("重设超时后应从新周期开始检查")
		}
		time.Sleep(time.Second)
		if work.Err() != context.Canceled {
			t.Fatal("原上下文结束后仍应按时取消独立任务")
		}
	})
}

func TestActivityTimerZeroTimeout(t *testing.T) {
	for _, d := range []time.Duration{0, -time.Second} {
		ctx, cancel := context.WithCancel(t.Context())
		timer := CancelAfterInactivity(ctx, cancel, d)
		if ctx.Err() != context.Canceled || timer.Snapshot().Active {
			t.Fatalf("超时为 %v 时应立即取消", d)
		}
		cancel()
	}
}

func TestActivityTimerNonBlocking(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var timer *ActivityTimer
		var calls atomic.Int32
		timer = CancelAfterInactivity(t.Context(), func() {
			calls.Add(1)
			if timer.Snapshot().Active {
				t.Error("执行回调前应停止检查")
			}
			timer.SetTimeout(0)
		}, time.Hour)

		var wg sync.WaitGroup
		for range 32 {
			wg.Go(func() {
				timer.Update()
				timer.SetTimeout(time.Second)
				timer.Snapshot()
				timer.SetTimeout(0)
			})
		}
		wg.Wait()
		timer.Update()
		timer.SetTimeout(time.Second)
		time.Sleep(2 * time.Hour)
		if got := timer.Snapshot(); calls.Load() != 1 || got.Active || got.Updated {
			t.Fatalf("回调执行了 %d 次，最终状态为 %+v", calls.Load(), got)
		}
	})
}
