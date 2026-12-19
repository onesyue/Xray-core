package task_test

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common"
	. "github.com/xtls/xray-core/common/task"
)

func TestPeriodicInvalidConfig(t *testing.T) {
	p := &Periodic{Interval: time.Second}
	if err := p.Start(); err != ErrNilCallback {
		t.Fatalf("nil Execute = %v", err)
	}
	p.Execute = func() error { t.Fatal("invalid periodic task ran"); return nil }
	for _, interval := range []time.Duration{0, -time.Second} {
		p.Interval = interval
		if err := p.Start(); err != ErrInvalidInterval {
			t.Fatalf("interval %v = %v", interval, err)
		}
	}
}

func TestPeriodicRestartDuringExecution(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
	}{
		{"success", nil},
		{"failure", errors.New("old run failed")},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int32
				release := make(chan struct{})
				p := &Periodic{Interval: time.Hour, Execute: func() error {
					calls.Add(1)
					<-release
					return test.err
				}}
				first := make(chan error, 1)
				go func() { first <- p.Start() }()
				synctest.Wait()
				var wg sync.WaitGroup
				for range 8 {
					wg.Go(func() { common.Must(p.Close()) })
				}
				wg.Wait()
				p.Interval = time.Second
				p.Execute = func() error {
					calls.Add(1)
					return nil
				}
				common.Must(p.Start())
				common.Must(p.Start())
				close(release)
				if err := <-first; err != test.err {
					t.Fatalf("old run returned %v", err)
				}
				time.Sleep(2500 * time.Millisecond)
				common.Must(p.Close())
				time.Sleep(2 * time.Second)
				if got := calls.Load(); got != 4 {
					t.Fatalf("two starts and two ticks, got %d calls", got)
				}
			})
		})
	}
}

func TestPeriodicTaskStop(t *testing.T) {
	var value atomic.Int32
	task := &Periodic{
		Interval: time.Second * 2,
		Execute: func() error {
			value.Add(1)
			return nil
		},
	}
	common.Must(task.Start())
	time.Sleep(time.Second * 5)
	common.Must(task.Close())
	if got := value.Load(); got != 3 {
		t.Fatal("expected 3, but got ", got)
	}
	time.Sleep(time.Second * 4)
	if got := value.Load(); got != 3 {
		t.Fatal("expected 3, but got ", got)
	}
	common.Must(task.Start())
	time.Sleep(time.Second * 3)
	if got := value.Load(); got != 5 {
		t.Fatal("Expected 5, but ", got)
	}
	common.Must(task.Close())
}
