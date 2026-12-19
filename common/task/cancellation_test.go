package task_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/task"
)

func TestRunCanceled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		called := false
		err := task.Run(ctx, func() error { called = true; return nil })
		synctest.Wait()
		if err != context.Canceled || called {
			t.Fatalf("Run returned %v, task started = %v", err, called)
		}
	})
}

func TestRunLateResults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		release := make(chan struct{})
		result := make(chan error, 1)
		wait := func() error {
			<-release
			return errors.New("late error")
		}
		go func() { result <- task.Run(ctx, wait, wait, wait) }()
		synctest.Wait()
		cancel()
		if err := <-result; err != context.Canceled {
			t.Fatalf("Run returned %v", err)
		}
		close(release)
		// synctest checks that all three senders can exit after Run returns.
	})
}

func TestPeriodicRestartDuringExecute(t *testing.T) {
	for _, oldErr := range []error{nil, errors.New("old run failed")} {
		synctest.Test(t, func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			p := &task.Periodic{Interval: time.Second, Execute: func() error {
				if calls.Add(1) == 1 {
					close(entered)
					<-release
					return oldErr
				}
				return nil
			}}
			defer p.Close()
			done := make(chan error, 1)
			go func() { done <- p.Start() }()
			<-entered
			p.Close()
			if err := p.Start(); err != nil {
				t.Fatal(err)
			}
			close(release)
			if err := <-done; err != oldErr {
				t.Fatalf("old Start returned %v, want %v", err, oldErr)
			}
			time.Sleep(time.Second)
			synctest.Wait()
			if got := calls.Load(); got != 3 {
				t.Fatalf("old result %v left %d calls, want 3", oldErr, got)
			}
		})
	}
}
