package peer_test

import (
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/peer"
)

func TestAverageLatency(t *testing.T) {
	var latency peer.AverageLatency
	if got := latency.Value(); got != 0 {
		t.Fatalf("initial latency = %d, want 0", got)
	}
	latency.Update(9)
	if got := latency.Value(); got != 6 {
		t.Fatalf("first latency = %d, want 6", got)
	}
	var wg sync.WaitGroup
	wg.Go(func() { latency.Update(12) })
	wg.Go(func() {
		if got := latency.Value(); got != 6 && got != 10 {
			t.Errorf("concurrent latency = %d, want 6 or 10", got)
		}
	})
	wg.Wait()
	if got := latency.Value(); got != 10 {
		t.Errorf("final latency = %d, want 10", got)
	}
}
