package stats_test

import (
	"sync"
	"testing"
	"testing/synctest"

	"github.com/xtls/xray-core/app/stats"
	"github.com/xtls/xray-core/common"
)

func TestChannelShutdown(t *testing.T) {
	for _, blocking := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			c := stats.NewChannel(&stats.ChannelConfig{Blocking: blocking})
			common.Must(c.Start())
			sub, err := c.Subscribe()
			common.Must(err)
			c.Publish(t.Context(), "pending")
			synctest.Wait()
			published := make(chan struct{})
			go func() {
				c.Publish(t.Context(), "queued")
				close(published)
			}()
			synctest.Wait()
			common.Must(c.Close())
			synctest.Wait()
			select {
			case <-published:
			default:
				t.Fatal("publisher still blocked after shutdown")
			}
			if _, open := <-sub; open || len(c.Subscribers()) != 0 {
				t.Fatal("old subscriber survived close")
			}
			c.Publish(t.Context(), "closed")
			common.Must(c.Start())
			defer c.Close()
			next, err := c.Subscribe()
			common.Must(err)
			c.Publish(t.Context(), "new")
			if <-next != "new" {
				t.Fatal("message crossed restart")
			}
		})
	}
}

func TestChannelSubscriberSnapshot(t *testing.T) {
	c := stats.NewChannel(&stats.ChannelConfig{BufferSize: 1})
	sub, err := c.Subscribe()
	common.Must(err)
	c.Subscribers()[0] = nil
	if c.Subscribers()[0] != sub {
		t.Fatal("subscriber list aliases internal state")
	}
	c.Publish(t.Context(), "before start")
	common.Must(c.Start())
	defer c.Close()
	if <-sub != "before start" {
		t.Fatal("lost queued message")
	}
}

func TestConcurrentChannelRestart(t *testing.T) {
	c := stats.NewChannel(&stats.ChannelConfig{BufferSize: 1})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 32 {
				common.Must(c.Start())
				if c.Running() {
					c.Publish(t.Context(), "event")
				}
				common.Must(c.Close())
			}
		})
	}
	wg.Wait()
	if c.Running() {
		t.Fatal("channel still running")
	}
}
