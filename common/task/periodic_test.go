package task_test

import (
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common"
	. "github.com/xtls/xray-core/common/task"
)

func TestPeriodicTaskStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Uint64
		task := &Periodic{
			Interval: 2 * time.Second,
			Execute: func() error {
				calls.Add(1)
				return nil
			},
		}
		check := func(count uint64, running bool) {
			t.Helper()
			synctest.Wait()
			if got := task.Snapshot(); calls.Load() != count || got != (PeriodicStats{Running: running, Executions: count}) {
				t.Fatalf("期望执行 %d 次，实际执行 %d 次，状态为 %+v", count, calls.Load(), got)
			}
		}
		common.Must(task.Start())
		common.Must(task.Start())
		check(1, true)
		time.Sleep(5 * time.Second)
		common.Must(task.Close())
		time.Sleep(4 * time.Second)
		check(3, false)
		common.Must(task.Start())
		time.Sleep(3 * time.Second)
		check(5, true)
		common.Must(task.Close())
	})
}

func TestPeriodicNonPositiveInterval(t *testing.T) {
	for _, interval := range []time.Duration{0, -time.Second} {
		calls := 0
		task := &Periodic{Interval: interval, Execute: func() error {
			calls++
			return nil
		}}
		common.Must(task.Start())
		if got := task.Snapshot(); calls != 1 || got != (PeriodicStats{Executions: 1}) {
			t.Fatalf("间隔为 %v 时应只执行一次：%+v", interval, got)
		}
	}
}

func TestPeriodicRestartDuringExecute(t *testing.T) {
	for _, result := range []error{nil, errors.New("旧任务失败")} {
		synctest.Test(t, func(t *testing.T) {
			entered := make(chan struct{})
			release := make(chan struct{})
			done := make(chan error, 1)
			task := &Periodic{Interval: time.Second}
			task.Execute = func() error {
				if task.Snapshot().Executions == 1 {
					close(entered)
					<-release
					return result
				}
				return nil
			}
			go func() { done <- task.Start() }()
			<-entered
			common.Must(task.Close())
			common.Must(task.Start())
			close(release)
			if err := <-done; err != result {
				t.Fatalf("旧任务返回错误异常：%v", err)
			}
			time.Sleep(2500 * time.Millisecond)
			synctest.Wait()
			want := PeriodicStats{Running: true, Executions: 4}
			if result != nil {
				want.Failures = 1
			}
			if got := task.Snapshot(); got != want {
				t.Fatalf("旧任务不应终止新任务或重复调度：%+v", got)
			}
			common.Must(task.Close())
			time.Sleep(2 * time.Second)
			synctest.Wait()
			if got := task.Snapshot(); got.Running || got.Executions != want.Executions {
				t.Fatalf("关闭后仍有任务执行：%+v", got)
			}
		})
	}
}

func TestPeriodicRestartAfterError(t *testing.T) {
	failure := errors.New("执行失败")
	task := &Periodic{Interval: time.Hour, Execute: func() error { return failure }}
	if err := task.Start(); err != failure || task.Snapshot().Running {
		t.Fatalf("执行失败后应停止：%v", err)
	}
	task.Execute = func() error { return nil }
	common.Must(task.Start())
	defer task.Close()
	if got := task.Snapshot(); got != (PeriodicStats{Running: true, Executions: 2, Failures: 1}) {
		t.Fatalf("重启后的统计不符：%+v", got)
	}
}
