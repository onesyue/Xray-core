package pubsub_test

import (
	"sync"
	"testing"
	"testing/synctest"

	. "github.com/xtls/xray-core/common/signal/pubsub"
)

func TestConcurrentPublishAndClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service := NewService()
		sub := service.Subscribe("a")
		var wg sync.WaitGroup
		for i := range 32 {
			wg.Go(func() { service.Publish("a", i) })
			wg.Go(func() { sub.Close() })
		}
		if err := sub.Close(); err != nil || !sub.IsClosed() {
			t.Fatalf("close failed: %v", err)
		}
		pending := len(sub.Wait())
		wg.Wait()
		service.Publish("a", 42)
		if got := len(sub.Wait()); got != pending {
			t.Fatalf("messages after close: %d -> %d", pending, got)
		}
	})
}

func TestPubsub(t *testing.T) {
	service := NewService()

	sub := service.Subscribe("a")
	service.Publish("a", 1)

	select {
	case v := <-sub.Wait():
		if v != 1 {
			t.Error("expected subscribed value 1, but got ", v)
		}
	default:
		t.Fail()
	}

	sub.Close()
	service.Publish("a", 2)

	select {
	case <-sub.Wait():
		t.Fail()
	default:
	}

	service.Cleanup()
}
