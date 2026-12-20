package command_test

import (
	"context"
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/xtls/xray-core/app/stats"
	. "github.com/xtls/xray-core/app/stats/command"
	"github.com/xtls/xray-core/common"
	feature_stats "github.com/xtls/xray-core/features/stats"
)

func TestUserTrafficResetScope(t *testing.T) {
	m, err := stats.NewManager(t.Context(), &stats.Config{})
	common.Must(err)
	online, err := m.RegisterOnlineMap("user>>>alice>>>online")
	common.Must(err)
	online.AddIP("client")
	otherMap, err := m.RegisterOnlineMap("other>>>offline>>>online")
	common.Must(err)
	otherMap.AddIP("client")
	up, err := m.RegisterCounter("user>>>alice>>>traffic>>>uplink")
	common.Must(err)
	down, err := m.RegisterCounter("user>>>alice>>>traffic>>>downlink")
	common.Must(err)
	up.Set(9)
	down.Set(11)
	for _, name := range []string{
		"user>>>offline>>>traffic>>>uplink",
		"other>>alice>>>traffic>>>downlink",
		">>>traffic>>>uplink",
	} {
		c, err := m.RegisterCounter(name)
		common.Must(err)
		c.Set(23)
	}

	s := NewStatsServer(m)
	for _, reset := range []bool{false, true} {
		resp, err := s.GetUsersStats(t.Context(), &GetUsersStatsRequest{IncludeTraffic: true, Reset_: reset})
		common.Must(err)
		if len(resp.Users) != 1 || resp.Users[0].Email != "alice" ||
			resp.Users[0].Traffic.Uplink != 9 || resp.Users[0].Traffic.Downlink != 11 {
			t.Fatalf("unexpected user snapshot with reset=%t: %v", reset, resp)
		}
	}
	m.VisitCounters(func(name string, c feature_stats.Counter) bool {
		want := int64(23)
		if c == up || c == down {
			want = 0
		}
		if got := c.Value(); got != want {
			t.Errorf("%q after reset = %d, want %d", name, got, want)
		}
		return true
	})
}

func TestConcurrentStatsReset(t *testing.T) {
	const name = "user>>>alice>>>traffic>>>uplink"
	m, err := stats.NewManager(t.Context(), &stats.Config{})
	common.Must(err)
	c, err := m.RegisterCounter(name)
	common.Must(err)
	other, err := m.RegisterCounter("unrelated")
	common.Must(err)
	other.Set(17)
	online, err := m.RegisterOnlineMap("user>>>alice>>>online")
	common.Must(err)
	online.AddIP("client")
	s := NewStatsServer(m)
	// All three RPCs drain the same counter. A split load and store can
	// lose increments or return one batch to more than one caller.
	readers := []func() int64{
		func() int64 {
			resp, err := s.GetStats(t.Context(), &GetStatsRequest{Name: name, Reset_: true})
			common.Must(err)
			return resp.Stat.Value
		},
		func() int64 {
			resp, err := s.QueryStats(t.Context(), &QueryStatsRequest{Pattern: "alice", Reset_: true})
			common.Must(err)
			return resp.Stat[0].Value
		},
		func() int64 {
			resp, err := s.GetUsersStats(t.Context(), &GetUsersStatsRequest{IncludeTraffic: true, Reset_: true})
			common.Must(err)
			return resp.Users[0].Traffic.Uplink
		},
	}
	const writers, increments = 4, 1000
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range writers {
		wg.Go(func() {
			<-start
			for range increments {
				c.Add(1)
			}
		})
	}
	totals := make([]int64, len(readers))
	for i, read := range readers {
		wg.Go(func() {
			<-start
			for range 100 {
				totals[i] += read()
			}
		})
	}
	close(start)
	wg.Wait()
	got := c.Value()
	for _, n := range totals {
		got += n
	}
	if got != writers*increments || other.Value() != 17 {
		t.Fatalf("resets %v + balance %d = %d, want %d; unrelated = %d", totals, c.Value(), got, writers*increments, other.Value())
	}
}

func TestGetStats(t *testing.T) {
	m, err := stats.NewManager(context.Background(), &stats.Config{})
	common.Must(err)

	sc, err := m.RegisterCounter("test_counter")
	common.Must(err)

	testCases := []struct {
		name  string
		reset bool
		value int64
		err   bool
	}{
		{
			name: "counterNotExist",
			err:  true,
		},
		{
			name:  "test_counter",
			value: 1,
		},
		{
			name:  "test_counter",
			reset: true,
			value: 1,
		},
		{
			name:  "test_counter",
			value: 0,
		},
	}
	// Exercise both the built-in snapshot and the stable interface fallback.
	for _, manager := range []feature_stats.Manager{m, struct{ feature_stats.Manager }{m}} {
		sc.Set(1)
		s := NewStatsServer(manager)
		for _, tc := range testCases {
			resp, err := s.GetStats(context.Background(), &GetStatsRequest{
				Name:   tc.name,
				Reset_: tc.reset,
			})
			if tc.err {
				if err == nil {
					t.Error("nil error: ", tc.name)
				}
			} else {
				common.Must(err)
				if r := cmp.Diff(resp.Stat, &Stat{Name: tc.name, Value: tc.value}, cmpopts.IgnoreUnexported(Stat{})); r != "" {
					t.Error(r)
				}
			}
		}
	}
}

type hiddenCounters struct{ *stats.Manager }

func (hiddenCounters) GetCounter(string) feature_stats.Counter { return nil }

func TestGetStatsHonorsLookupOverride(t *testing.T) {
	m, err := stats.NewManager(t.Context(), &stats.Config{})
	common.Must(err)
	c, err := m.RegisterCounter("hidden")
	common.Must(err)
	c.Set(7)
	s := NewStatsServer(hiddenCounters{m})
	resp, err := s.GetStats(t.Context(), &GetStatsRequest{Name: "hidden", Reset_: true})
	if err == nil || resp != nil || c.Value() != 7 {
		t.Fatalf("lookup override bypassed: response=%v, error=%v, value=%d", resp, err, c.Value())
	}
}

func TestQueryStats(t *testing.T) {
	m, err := stats.NewManager(context.Background(), &stats.Config{})
	common.Must(err)

	sc1, err := m.RegisterCounter("test_counter")
	common.Must(err)
	sc1.Set(1)

	sc2, err := m.RegisterCounter("test_counter_2")
	common.Must(err)
	sc2.Set(2)

	sc3, err := m.RegisterCounter("test_counter_3")
	common.Must(err)
	sc3.Set(3)

	s := NewStatsServer(m)
	resp, err := s.QueryStats(context.Background(), &QueryStatsRequest{
		Pattern: "counter_",
	})
	common.Must(err)
	if r := cmp.Diff(resp.Stat, []*Stat{
		{Name: "test_counter_2", Value: 2},
		{Name: "test_counter_3", Value: 3},
	}, cmpopts.SortSlices(func(s1, s2 *Stat) bool { return s1.Name < s2.Name }),
		cmpopts.IgnoreUnexported(Stat{})); r != "" {
		t.Error(r)
	}
}
