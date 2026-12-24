package command_test

import (
	"context"
	"math"
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/xtls/xray-core/app/stats"
	. "github.com/xtls/xray-core/app/stats/command"
	"github.com/xtls/xray-core/common"
	feature_stats "github.com/xtls/xray-core/features/stats"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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

func checkRPCError[Req, Resp any](t *testing.T, call func(context.Context, *Req) (*Resp, error), req *Req, want codes.Code) {
	t.Helper()
	resp, err := call(t.Context(), req)
	if resp != nil || status.Code(err) != want {
		t.Fatalf("got (%v, %v), want nil response and %v", resp, err, want)
	}
}

func TestNilRequests(t *testing.T) {
	m, err := stats.NewManager(t.Context(), nil)
	common.Must(err)
	s := NewStatsServer(m)
	checkRPCError(t, s.GetStats, nil, codes.InvalidArgument)
	checkRPCError(t, s.GetStatsOnline, nil, codes.InvalidArgument)
	checkRPCError(t, s.GetStatsOnlineIpList, nil, codes.InvalidArgument)
	checkRPCError(t, s.GetAllOnlineUsers, nil, codes.InvalidArgument)
	checkRPCError(t, s.GetUsersStats, nil, codes.InvalidArgument)
	checkRPCError(t, s.QueryStats, nil, codes.InvalidArgument)
	checkRPCError(t, s.GetSysStats, nil, codes.InvalidArgument)
}

func TestMissingManager(t *testing.T) {
	for _, tc := range []struct {
		name    string
		manager feature_stats.Manager
	}{{"nil", nil}, {"typed nil", (*stats.Manager)(nil)}} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewStatsServer(tc.manager)
			checkRPCError(t, s.GetStats, &GetStatsRequest{}, codes.Unavailable)
			checkRPCError(t, s.GetStatsOnline, &GetStatsRequest{}, codes.Unavailable)
			checkRPCError(t, s.GetStatsOnlineIpList, &GetStatsRequest{}, codes.Unavailable)
			checkRPCError(t, s.GetAllOnlineUsers, &GetAllOnlineUsersRequest{}, codes.Unavailable)
			checkRPCError(t, s.GetUsersStats, &GetUsersStatsRequest{}, codes.Unavailable)
			checkRPCError(t, s.QueryStats, &QueryStatsRequest{}, codes.Unavailable)
			if resp, err := s.GetSysStats(t.Context(), &SysStatsRequest{}); err != nil || resp == nil {
				t.Fatalf("system stats require no manager, got (%v, %v)", resp, err)
			}
		})
	}
}

func TestQueryStatsReset(t *testing.T) {
	m, err := stats.NewManager(t.Context(), nil)
	common.Must(err)
	target, err := m.RegisterCounter("target")
	common.Must(err)
	other, err := m.RegisterCounter("other")
	common.Must(err)
	target.Set(math.MaxInt64)
	target.Add(1)
	other.Set(math.MinInt64)
	s := NewStatsServer(m)
	resp, err := s.QueryStats(t.Context(), &QueryStatsRequest{Pattern: "target", Reset_: true})
	common.Must(err)
	if len(resp.GetStat()) != 1 || resp.Stat[0].GetName() != "target" || resp.Stat[0].GetValue() != math.MaxInt64 {
		t.Fatalf("unexpected reset response: %v", resp)
	}
	if target.Value() != 0 || other.Value() != math.MinInt64 {
		t.Fatal("query reset did not respect the filter")
	}
	resp, err = s.QueryStats(t.Context(), &QueryStatsRequest{})
	common.Must(err)
	if len(resp.GetStat()) != 2 || other.Value() != math.MinInt64 {
		t.Fatal("empty query should read all counters without resetting")
	}
}

func TestGetUsersStatsReset(t *testing.T) {
	m, err := stats.NewManager(t.Context(), nil)
	common.Must(err)
	for _, name := range []string{"user>>>alice>>>online", "other>>>offline>>>online", "user>>>online"} {
		om, err := m.RegisterOnlineMap(name)
		common.Must(err)
		om.AddIP("192.0.2.1")
	}
	const up, down = "user>>>alice>>>traffic>>>uplink", "user>>>alice>>>traffic>>>downlink"
	untouched := []string{
		"user>>>offline>>>traffic>>>uplink",
		"test>>>alice>>>traffic>>>downlink",
		"user>>>traffic>>>uplink",
		">>>traffic>>>downlink",
	}
	for i, name := range append([]string{up, down}, untouched...) {
		c, err := m.RegisterCounter(name)
		common.Must(err)
		c.Set(int64(i + 1))
	}
	s := NewStatsServer(m)
	resp, err := s.GetUsersStats(t.Context(), &GetUsersStatsRequest{Reset_: true})
	common.Must(err)
	if len(resp.GetUsers()) != 1 || resp.Users[0].GetEmail() != "alice" || resp.Users[0].GetTraffic() != nil {
		t.Errorf("unexpected online users: %v", resp)
	}
	resp, err = s.GetUsersStats(t.Context(), &GetUsersStatsRequest{IncludeTraffic: true, Reset_: true})
	common.Must(err)
	if len(resp.GetUsers()) != 1 || resp.Users[0].GetTraffic().GetUplink() != 1 || resp.Users[0].GetTraffic().GetDownlink() != 2 {
		t.Fatalf("unexpected pre-reset traffic: %v", resp)
	}
	if m.GetCounter(up).Value() != 0 || m.GetCounter(down).Value() != 0 {
		t.Fatal("online user's traffic was not reset")
	}
	for i, name := range untouched {
		if got := m.GetCounter(name).Value(); got != int64(i+3) {
			t.Errorf("unrelated counter %q changed to %d", name, got)
		}
	}
}

// A custom manager can return an interface containing a nil pointer.
type nilEntryManager struct{ feature_stats.Manager }

func (nilEntryManager) GetCounter(string) feature_stats.Counter     { return (*stats.Counter)(nil) }
func (nilEntryManager) GetOnlineMap(string) feature_stats.OnlineMap { return (*stats.OnlineMap)(nil) }
func (nilEntryManager) VisitCounters(visit func(string, feature_stats.Counter) bool) {
	visit("user>>>alice>>>traffic>>>uplink", (*stats.Counter)(nil))
}
func (nilEntryManager) VisitOnlineMaps(visit func(string, feature_stats.OnlineMap) bool) {
	if visit("user>>>missing>>>online", (*stats.OnlineMap)(nil)) {
		om := stats.NewOnlineMap()
		om.AddIP("192.0.2.1")
		visit("user>>>alice>>>online", om)
	}
}

func TestNilStatsEntries(t *testing.T) {
	s := NewStatsServer(nilEntryManager{})
	checkRPCError(t, s.GetStats, &GetStatsRequest{Reset_: true}, codes.NotFound)
	checkRPCError(t, s.GetStatsOnline, &GetStatsRequest{}, codes.NotFound)
	checkRPCError(t, s.GetStatsOnlineIpList, &GetStatsRequest{}, codes.NotFound)
	query, err := s.QueryStats(t.Context(), &QueryStatsRequest{Reset_: true})
	common.Must(err)
	if query == nil || len(query.Stat) != 0 {
		t.Fatalf("unexpected query response: %v", query)
	}
	users, err := s.GetUsersStats(t.Context(), &GetUsersStatsRequest{IncludeTraffic: true, Reset_: true})
	common.Must(err)
	if len(users.GetUsers()) != 1 || users.Users[0].GetEmail() != "alice" || users.Users[0].GetTraffic() == nil {
		t.Fatalf("unexpected users response: %v", users)
	}
}
