package command_test

import (
	"context"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/xtls/xray-core/app/stats"
	. "github.com/xtls/xray-core/app/stats/command"
	"github.com/xtls/xray-core/common"
)

func TestGetStats(t *testing.T) {
	m, err := stats.NewManager(context.Background(), &stats.Config{})
	common.Must(err)

	sc, err := m.RegisterCounter("test_counter")
	common.Must(err)

	sc.Set(1)

	s := NewStatsServer(m)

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
			reset: true,
			value: 1,
		},
		{
			name:  "test_counter",
			value: 0,
		},
	}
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

func TestGetUsersStatsResetScope(t *testing.T) {
	m, err := stats.NewManager(t.Context(), &stats.Config{})
	common.Must(err)
	online, err := m.RegisterOnlineMap("user>>>alpha>>>online")
	common.Must(err)
	online.AddIP("peer")
	foreign, err := m.RegisterOnlineMap("fake>>>beta>>>online")
	common.Must(err)
	foreign.AddIP("other")
	other := []string{"fake>>>alpha>>>traffic>>>uplink", ">>>traffic>>>uplink", ">>>traffic>>>downlink", "user>>>beta>>>traffic>>>uplink", "user>>>alpha>>>other"}
	for _, name := range other {
		c, err := m.RegisterCounter(name)
		common.Must(err)
		c.Set(27)
	}
	up, err := m.RegisterCounter("user>>>alpha>>>traffic>>>uplink")
	common.Must(err)
	down, err := m.RegisterCounter("user>>>alpha>>>traffic>>>downlink")
	common.Must(err)
	up.Set(7)
	down.Set(11)
	s := NewStatsServer(m)
	for _, reset := range []bool{false, true} {
		got, err := s.GetUsersStats(t.Context(), &GetUsersStatsRequest{IncludeTraffic: true, Reset_: reset})
		if err != nil || len(got.Users) != 1 || got.Users[0].GetTraffic().GetUplink() != 7 || got.Users[0].GetTraffic().GetDownlink() != 11 {
			t.Fatal("wrong traffic totals")
		}
	}
	if up.Value() != 0 || down.Value() != 0 {
		t.Fatal("user counters not reset")
	}
	for _, name := range other {
		if m.GetCounter(name).Value() != 27 {
			t.Fatal("unrelated counter reset")
		}
	}
}
