package burst_test

import (
	"math"
	reflect "reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/app/observatory/burst"
)

func TestHealthPingResults(t *testing.T) {
	rtts := []int64{60, 140, 60, 140, 60, 60, 140, 60, 140}
	hr := burst.NewHealthPingResult(4, time.Hour)
	for _, rtt := range rtts {
		hr.Put(time.Duration(rtt))
	}
	rttFailed := time.Duration(math.MaxInt64)
	expected := &burst.HealthPingStats{
		All:       4,
		Fail:      0,
		Deviation: 40,
		Average:   100,
		Max:       140,
		Min:       60,
	}
	actual := hr.Get()
	if !reflect.DeepEqual(expected, actual) {
		t.Errorf("expected: %v, actual: %v", expected, actual)
	}
	hr.Put(rttFailed)
	hr.Put(rttFailed)
	expected.Fail = 2
	actual = hr.Get()
	if !reflect.DeepEqual(expected, actual) {
		t.Errorf("failed half-failures test, expected: %v, actual: %v", expected, actual)
	}
	hr.Put(rttFailed)
	hr.Put(rttFailed)
	expected = &burst.HealthPingStats{
		All:       4,
		Fail:      4,
		Deviation: 0,
		Average:   0,
		Max:       0,
		Min:       0,
	}
	actual = hr.Get()
	if !reflect.DeepEqual(expected, actual) {
		t.Errorf("failed all-failures test, expected: %v, actual: %v", expected, actual)
	}
}

func TestHealthPingResultsIgnoreOutdated(t *testing.T) {
	synctest.Test(t, checkOutdated)
}

func checkOutdated(t *testing.T) {
	rtts := []int64{60, 140, 60, 140}
	hr := burst.NewHealthPingResult(4, time.Duration(10)*time.Millisecond)
	for i, rtt := range rtts {
		if i == 2 {
			// wait for previous 2 outdated
			<-time.After(11 * time.Millisecond)
		}
		hr.Put(time.Duration(rtt))
	}
	hr.Get()
	expected := &burst.HealthPingStats{
		All:       2,
		Fail:      0,
		Deviation: 40,
		Average:   100,
		Max:       140,
		Min:       60,
	}
	actual := hr.Get()
	if !reflect.DeepEqual(expected, actual) {
		t.Errorf("failed 'half-outdated' test, expected: %v, actual: %v", expected, actual)
	}
	// wait for all outdated
	<-time.After(11 * time.Millisecond)
	expected = &burst.HealthPingStats{
		All:       0,
		Fail:      0,
		Deviation: 0,
		Average:   0,
		Max:       0,
		Min:       0,
	}
	actual = hr.Get()
	if !reflect.DeepEqual(expected, actual) {
		t.Errorf("failed 'outdated / not-tested' test, expected: %v, actual: %v", expected, actual)
	}

	hr.Put(time.Duration(60))
	expected = &burst.HealthPingStats{
		All:  1,
		Fail: 0,
		// 1 sample, std=0.5rtt
		Deviation: 30,
		Average:   60,
		Max:       60,
		Min:       60,
	}
	actual = hr.Get()
	if !reflect.DeepEqual(expected, actual) {
		t.Errorf("expected: %v, actual: %v", expected, actual)
	}
}

func TestHealthPingResultCacheBoundaries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Even a large configured window should only allocate for actual samples.
		sparse := burst.NewHealthPingResult(math.MaxInt, time.Hour)
		sparse.Put(2)
		if got := sparse.GetWithCache(); got.All != 1 || got.Average != 2 {
			t.Fatalf("sparse window = %+v", got)
		}

		r := burst.NewHealthPingResult(2, 10*time.Second)
		r.Put(1)
		r.Put(math.MaxInt64)
		time.Sleep(time.Second)
		r.Put(3)
		got := r.GetWithCache()
		if got.All != 2 || got.Fail != 1 || got.Average != 3 {
			t.Fatalf("wrapped window = %+v", got)
		}
		got.All = 99
		time.Sleep(9 * time.Second)
		if got := r.GetWithCache(); got.All != 2 || got.Fail != 1 {
			t.Fatalf("cache changed at the inclusive validity boundary = %+v", got)
		}
		time.Sleep(time.Nanosecond)
		if got := r.GetWithCache(); got.All != 1 || got.Fail != 0 || got.Average != 3 {
			t.Fatalf("expired failure in wrapped cache = %+v", got)
		}
		time.Sleep(time.Second)
		if got := r.GetWithCache(); *got != (burst.HealthPingStats{}) {
			t.Fatalf("expired window = %+v", got)
		}
		r.Put(5)
		if got := r.GetWithCache(); got.All != 1 || got.Average != 5 {
			t.Fatalf("reused window = %+v", got)
		}
	})
}
