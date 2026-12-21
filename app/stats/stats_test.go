package stats_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	. "github.com/xtls/xray-core/app/stats"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/features/stats"
)

func TestInterface(t *testing.T) {
	_ = stats.Manager(new(Manager))
}

func TestManagerDiagnostics(t *testing.T) {
	m, err := NewManager(t.Context(), &Config{})
	common.Must(err)
	_, err = m.RegisterCounter("private-name")
	common.Must(err)
	om, err := m.RegisterOnlineMap("private-name")
	common.Must(err)
	om.AddIP("private-address")
	om.AddIP("private-address")
	c, err := m.RegisterChannel("first")
	common.Must(err)
	var missing context.Context
	c.Publish(missing, "disabled")
	if m.DiagnosticSnapshot() != (StatsSnapshot{}) {
		t.Fatal("diagnostics should be disabled by default")
	}
	m.SetDiagnosticsEnabled(true)
	want := StatsSnapshot{Counters: 1, OnlineMaps: 1, OnlineEntries: 1, Channels: 1}
	if got := m.DiagnosticSnapshot(); got != want {
		t.Fatalf("registry snapshot = %+v, want %+v", got, want)
	}
	c.Publish(missing, nil)
	c.Publish(t.Context(), "queued before start")
	common.Must(m.UnregisterChannel("first"))
	c.Publish(t.Context(), "closed")
	next, err := m.GetOrRegisterChannel("second")
	common.Must(err)
	common.Must(next.Close())
	next.Publish(t.Context(), nil)
	m.SetDiagnosticsEnabled(true)
	want.DroppedChannelEvents = 4
	if got := m.DiagnosticSnapshot(); got != want {
		t.Fatalf("drop accounting across registrations = %+v, want %+v", got, want)
	}
	common.Must(m.UnregisterCounter("private-name"))
	common.Must(m.UnregisterOnlineMap("private-name"))
	common.Must(m.Close())
	m.SetDiagnosticsEnabled(false)
	if m.DiagnosticSnapshot() != (StatsSnapshot{}) {
		t.Fatal("disabled diagnostics exposed counts")
	}
	m.SetDiagnosticsEnabled(true)
	if m.DiagnosticSnapshot() != (StatsSnapshot{}) {
		t.Fatal("stale registry or drops after reset")
	}
}

func TestChannelDropAccounting(t *testing.T) {
	// Register outside synctest so the process-wide debug logger stays outside
	// the bubble. Restart inside to create the queue and signals there.
	m, err := NewManager(t.Context(), &Config{})
	common.Must(err)
	defer func() { common.Must(m.Close()) }()
	m.SetDiagnosticsEnabled(true)
	c, err := m.RegisterChannel("events")
	common.Must(err)
	common.Must(c.Close())
	synctest.Test(t, func(t *testing.T) {
		common.Must(c.Start())
		defer func() { common.Must(c.Close()) }()
		a, err := c.Subscribe()
		common.Must(err)
		b, err := c.Subscribe()
		common.Must(err)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		c.Publish(ctx, "immediate")
		synctest.Wait()
		if len(a) != 1 || len(b) != 1 || m.DiagnosticSnapshot().DroppedChannelEvents != 0 {
			t.Fatal("immediate non-blocking delivery was dropped")
		}
		for i := range cap(a) - 1 {
			c.Publish(t.Context(), i)
		}
		synctest.Wait()
		ctx, cancel = context.WithCancel(t.Context())
		c.Publish(ctx, "blocked")
		synctest.Wait()
		cancel()
		synctest.Wait()
		if got := m.DiagnosticSnapshot().DroppedChannelEvents; got != 1 {
			t.Fatalf("canceled publication should drop once across subscribers, got %d", got)
		}
		c.Publish(t.Context(), "pending")
		synctest.Wait()
		if m.DiagnosticSnapshot().DroppedChannelEvents != 1 {
			t.Fatal("deferred delivery counted as a drop")
		}
		common.Must(c.Close())
		if got := m.DiagnosticSnapshot().DroppedChannelEvents; got != 2 {
			t.Fatalf("shutdown should drop the pending publication once, total = %d", got)
		}
		common.Must(c.Start())
		c.Publish(t.Context(), nil)
		synctest.Wait()
		if got := m.DiagnosticSnapshot().DroppedChannelEvents; got != 3 {
			t.Fatalf("publication without subscribers was not counted, total = %d", got)
		}
	})
}

func TestConcurrentRegistration(t *testing.T) {
	m, err := NewManager(t.Context(), &Config{})
	common.Must(err)
	common.Must(m.Start())
	m.SetDiagnosticsEnabled(true)
	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() {
			for range 30 {
				counter, err := m.GetOrRegisterCounter("shared")
				common.Must(err)
				counter.Add(1)
				om, err := m.GetOrRegisterOnlineMap("shared")
				common.Must(err)
				om.AddIP("shared")
				c, err := m.GetOrRegisterChannel("shared")
				common.Must(err)
				c.Publish(t.Context(), nil)
				s := m.DiagnosticSnapshot()
				if s.Counters > 1 || s.Channels > 1 || s.OnlineMaps > 1 || s.OnlineEntries > s.OnlineMaps {
					t.Errorf("inconsistent registry: %+v", s)
				}
				om.RemoveIP("shared")
				common.Must(m.UnregisterChannel("shared"))
				common.Must(m.UnregisterCounter("shared"))
				common.Must(m.UnregisterOnlineMap("shared"))
			}
		})
	}
	wg.Wait()
	if m.GetCounter("shared") != nil || m.GetOnlineMap("shared") != nil || m.GetChannel("shared") != nil {
		t.Fatal("registration survived final unregister")
	}
	common.Must(m.Close())
}

func TestConcurrentRegisterAndReplace(t *testing.T) {
	m, err := NewManager(t.Context(), &Config{})
	common.Must(err)
	defer func() { common.Must(m.Close()) }()
	common.Must(m.Start())
	const name = "shared"
	const workers = 8
	var counters [workers]stats.Counter
	var channels [workers]stats.Channel
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			<-start
			c, err := m.RegisterCounter(name)
			if (c == nil) != (err != nil) {
				t.Error("inconsistent counter registration result")
			}
			counters[i] = c
			ch, err := m.RegisterChannel(name)
			if (ch == nil) != (err != nil) {
				t.Error("inconsistent channel registration result")
			}
			channels[i] = ch
		})
	}
	close(start)
	wg.Wait()
	counter, err := m.GetOrRegisterCounter(name)
	common.Must(err)
	channel, err := m.GetOrRegisterChannel(name)
	common.Must(err)
	var nc, nch int
	for i := range workers {
		if c := counters[i]; c != nil {
			nc++
			if c != counter {
				t.Error("registered counter was replaced")
			}
		}
		if ch := channels[i]; ch != nil {
			nch++
			if ch != channel {
				t.Error("registered channel was replaced")
			}
		}
	}
	if nc != 1 || nch != 1 || !channel.(*Channel).Running() {
		t.Fatalf("got %d counters, %d channels, running=%t", nc, nch, channel.(*Channel).Running())
	}
	sub, err := channel.Subscribe()
	common.Must(err)
	for range workers {
		wg.Go(func() {
			common.Must(m.UnregisterCounter(name))
			common.Must(m.UnregisterChannel(name))
		})
	}
	wg.Wait()
	select {
	case _, ok := <-sub:
		if ok {
			t.Fatal("old subscription received an unexpected value")
		}
	default:
		t.Fatal("old subscription remained open")
	}
	next, err := m.RegisterCounter(name)
	common.Must(err)
	replacement, err := m.RegisterChannel(name)
	common.Must(err)
	counter.Add(1)
	if counter == next || next.Value() != 0 || channel == replacement || !replacement.(*Channel).Running() {
		t.Fatal("replacement reused the previous registration")
	}
	listener, err := replacement.Subscribe()
	common.Must(err)
	channel.Publish(t.Context(), "stale")
	replacement.Publish(t.Context(), "current")
	select {
	case got := <-listener:
		if got != "current" {
			t.Fatalf("replacement delivered %v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("replacement failed to deliver")
	}
}

func TestRemovedChannelCannotRestart(t *testing.T) {
	for _, remove := range []string{"unregister", "close"} {
		t.Run(remove, func(t *testing.T) {
			m, err := NewManager(t.Context(), &Config{})
			common.Must(err)
			defer func() { common.Must(m.Close()) }()
			c, err := m.RegisterChannel("events")
			common.Must(err)
			defer func() { common.Must(c.Close()) }()
			var wg sync.WaitGroup
			wg.Go(func() { common.Must(m.Start()) })
			wg.Go(func() {
				if remove == "close" {
					common.Must(m.Close())
				} else {
					common.Must(m.UnregisterChannel("events"))
				}
			})
			wg.Wait()
			// A subscriber can retain a lookup across removal and start it late.
			if _, err := stats.SubscribeRunnableChannel(c); err == nil || c.(*Channel).Running() {
				t.Fatal("stale lookup restarted a removed channel")
			}
		})
	}
}

func TestStatsChannelRunnable(t *testing.T) {
	raw, err := common.CreateObject(context.Background(), &Config{})
	common.Must(err)

	m := raw.(stats.Manager)

	ch1, err := m.RegisterChannel("test.channel.1")
	c1 := ch1.(*Channel)
	common.Must(err)

	if c1.Running() {
		t.Fatalf("unexpected running channel: test.channel.%d", 1)
	}

	common.Must(m.Start())

	if !c1.Running() {
		t.Fatalf("unexpected non-running channel: test.channel.%d", 1)
	}

	ch2, err := m.RegisterChannel("test.channel.2")
	c2 := ch2.(*Channel)
	common.Must(err)

	if !c2.Running() {
		t.Fatalf("unexpected non-running channel: test.channel.%d", 2)
	}

	s1, err := c1.Subscribe()
	common.Must(err)
	common.Must(c1.Close())

	if c1.Running() {
		t.Fatalf("unexpected running channel: test.channel.%d", 1)
	}

	select { // Check all subscribers in closed channel are closed
	case _, ok := <-s1:
		if ok {
			t.Fatalf("unexpected non-closed subscriber in channel: test.channel.%d", 1)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("unexpected non-closed subscriber in channel: test.channel.%d", 1)
	}

	if len(c1.Subscribers()) != 0 { // Check subscribers in closed channel are emptied
		t.Fatalf("unexpected non-empty subscribers in channel: test.channel.%d", 1)
	}

	common.Must(m.Close())

	if c2.Running() {
		t.Fatalf("unexpected running channel: test.channel.%d", 2)
	}

	ch3, err := m.RegisterChannel("test.channel.3")
	c3 := ch3.(*Channel)
	common.Must(err)

	if c3.Running() {
		t.Fatalf("unexpected running channel: test.channel.%d", 3)
	}

	common.Must(c3.Start())
	common.Must(m.UnregisterChannel("test.channel.3"))

	if c3.Running() { // Test that unregistering will close the channel.
		t.Fatalf("unexpected running channel: test.channel.%d", 3)
	}
}

func TestUnavailableManager(t *testing.T) {
	for _, tc := range []struct {
		name string
		m    *Manager
	}{{"nil", nil}, {"uninitialized", new(Manager)}} {
		t.Run(tc.name, func(t *testing.T) {
			m := tc.m
			if m.Start() == nil {
				t.Fatal("unavailable manager started")
			}
			if c, err := m.RegisterCounter("c"); err == nil || c != nil {
				t.Fatal("registered counter")
			}
			if c, err := m.GetOrRegisterCounter("c"); err == nil || c != nil {
				t.Fatal("got or registered counter")
			}
			if om, err := m.RegisterOnlineMap("o"); err == nil || om != nil {
				t.Fatal("registered online map")
			}
			if om, err := m.GetOrRegisterOnlineMap("o"); err == nil || om != nil {
				t.Fatal("got or registered online map")
			}
			if c, err := m.RegisterChannel("ch"); err == nil || c != nil {
				t.Fatal("registered channel")
			}
			if c, err := m.GetOrRegisterChannel("ch"); err == nil || c != nil {
				t.Fatal("got or registered channel")
			}
			if m.GetCounter("c") != nil || m.GetOnlineMap("o") != nil || m.GetChannel("ch") != nil || len(m.GetAllOnlineUsers()) != 0 {
				t.Fatal("unavailable manager returned registry entries")
			}
			m.VisitCounters(nil)
			m.VisitOnlineMaps(nil)
			m.SetDiagnosticsEnabled(true)
			if m.DiagnosticSnapshot() != (StatsSnapshot{}) {
				t.Fatal("unexpected diagnostics")
			}
			common.Must(m.UnregisterCounter("c"))
			common.Must(m.UnregisterOnlineMap("o"))
			common.Must(m.UnregisterChannel("ch"))
			common.Must(m.Close())
		})
	}
}
