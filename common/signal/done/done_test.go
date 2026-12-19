package done_test

import (
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/signal/done"
)

func TestConcurrentClose(t *testing.T) {
	d := done.New()
	wait := d.Wait()
	if d.Done() {
		t.Fatal("new signal is closed")
	}
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			if err := d.Close(); err != nil || !d.Done() {
				t.Errorf("close failed: %v", err)
			}
			select {
			case <-wait:
			default:
				t.Error("waiter was not released")
			}
		})
	}
	wg.Wait()
}
