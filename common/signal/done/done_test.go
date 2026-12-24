package done_test

import (
	"sync"
	"testing"
	"testing/synctest"

	"github.com/xtls/xray-core/common/signal/done"
)

func TestCloseZeroInstance(t *testing.T) {
	var d done.Instance
	for range 2 {
		if err := d.Close(); err != nil || d.Done() || d.Wait() != nil {
			t.Fatal("zero instance must remain disabled")
		}
	}
}

func TestCloseCopies(t *testing.T) {
	original := done.New()
	other := *original
	wait := original.Wait()
	if wait != other.Wait() || original.Done() || other.Done() {
		t.Fatal("copies must start with the same open channel")
	}
	for _, d := range []*done.Instance{original, &other, original} {
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		if !original.Done() || !other.Done() || d.Wait() != wait {
			t.Fatal("Close must notify all copies on the original channel")
		}
	}
}

func TestConcurrentClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := done.New()
		var waiters, closers sync.WaitGroup
		for range 32 {
			waiters.Go(func() {
				<-d.Wait()
				if !d.Done() {
					t.Error("waiter woke before close")
				}
			})
		}
		synctest.Wait()
		for range 32 {
			other := *d
			closers.Go(func() {
				if err := other.Close(); err != nil || !d.Done() {
					t.Errorf("Close returned %v, done = %v", err, d.Done())
				}
			})
		}
		closers.Wait()
		waiters.Wait()
	})
}
