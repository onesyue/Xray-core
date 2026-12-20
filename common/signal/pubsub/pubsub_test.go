package pubsub_test

import (
	"sync"
	"testing"

	. "github.com/xtls/xray-core/common/signal/pubsub"
)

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

func TestClosePreservesQueuedMessages(t *testing.T) {
	service := NewService()
	sub := service.Subscribe("a")
	other := *sub
	service.Publish("a", 1)
	if err := other.Close(); err != nil || !sub.IsClosed() {
		t.Fatalf("close through copy returned %v, closed = %v", err, sub.IsClosed())
	}
	service.Publish("a", 2)
	if n := len(sub.Wait()); n != 1 {
		t.Fatalf("queued %d messages after close, want one", n)
	}
	if got := <-sub.Wait(); got != 1 {
		t.Fatalf("received %v, want the message queued before close", got)
	}
	select {
	case <-sub.Wait():
		t.Fatal("Close must leave the empty subscription channel open")
	default:
	}
}

func TestPublishConcurrentClose(t *testing.T) {
	service := NewService()
	for range 128 {
		sub := service.Subscribe("topic")
		start := make(chan struct{})
		var publishers sync.WaitGroup
		for i := range 8 {
			publishers.Go(func() {
				<-start
				service.Publish("topic", i)
			})
		}
		close(start)
		<-sub.Wait()
		if err := sub.Close(); err != nil {
			t.Fatal(err)
		}
		queued := len(sub.Wait())
		publishers.Wait()
		if n := len(sub.Wait()); n != queued {
			t.Fatalf("queue grew after Close returned, from %d to %d", queued, n)
		}
		if err := service.Cleanup(); err != nil {
			t.Fatal(err)
		}
	}
}
