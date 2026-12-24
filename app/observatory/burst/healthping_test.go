package burst

import (
	"context"
	"errors"
	"math"
	"net/http"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport/internet/tagged"
)

func TestHealthPingDiagnostics(t *testing.T) {
	off := NewHealthPing(t.Context(), nil, nil)
	defer off.StopScheduler()
	if off.diagnostics != nil {
		t.Fatal("diagnostics enabled by default")
	}
	ctx, snapshot := WithDiagnostics(t.Context())
	_, independent := WithDiagnostics(ctx)
	h := NewHealthPing(ctx, nil, &HealthPingConfig{
		Destination: "http://user:pass@sample.invalid/%zz", SamplingCount: 1,
	})
	defer h.StopScheduler()
	for _, tags := range [][]string{{"private"}, {"private"}, nil} {
		if err := h.Check(tags); err != nil {
			t.Fatal(err)
		}
	}
	h.Settings.Connectivity = "invalid%url"
	if err := h.Check([]string{"unreachable"}); err != nil {
		t.Fatal(err)
	}
	h.runRound(&pingWindow{ctx: ctx}, func() ([]string, error) {
		return nil, errors.New("private selector error")
	}, time.Second, 1)
	if len(h.Results) != 1 || h.Results["private"].Get().Fail != 1 {
		t.Fatal("empty manual check, network outage or selection failure changed results")
	}
	h.runRound(&pingWindow{ctx: ctx}, func() ([]string, error) { return nil, nil }, time.Second, 1)
	if len(h.Results) != 0 {
		t.Fatal("empty scheduled round did not evict stale results")
	}
	want := DiagnosticSnapshot{
		Rounds: 6, EmptyRounds: 2, SelectionFailures: 1,
		PingFailures: 2, ConnectivityFailures: 1, ResultEvictions: 1, SampleOverwrites: 1,
	}
	if got := snapshot(); got != want || independent() != (DiagnosticSnapshot{}) {
		t.Fatalf("snapshot = %+v, want %+v in this context only", got, want)
	}
	for _, field := range reflect.VisibleFields(reflect.TypeOf(snapshot())) {
		if field.Type.Kind() != reflect.Uint64 {
			t.Fatalf("non-counter field %s", field.Name)
		}
	}
}

func TestHealthPingSuccessAndTimeout(t *testing.T) {
	ctx, snapshot := WithDiagnostics(t.Context())
	h := NewHealthPing(ctx, nil, nil)
	defer h.StopScheduler()
	client := &pingClient{destination: "https://sample.invalid", httpClient: &http.Client{
		Transport: probeTransport(func(*http.Request) (*http.Response, error) {
			return &http.Response{Body: http.NoBody, StatusCode: http.StatusNoContent}, nil
		}),
	}}
	h.accept(&pingWindow{ctx: ctx}, h.ping(ctx, "a", client))
	client.httpClient.Transport = probeTransport(func(*http.Request) (*http.Response, error) {
		return nil, context.DeadlineExceeded
	})
	h.accept(&pingWindow{ctx: ctx}, h.ping(ctx, "a", client))
	if got := snapshot(); got != (DiagnosticSnapshot{PingSuccesses: 1, PingTimeouts: 1}) {
		t.Fatalf("ping outcomes = %+v", got)
	}
	if stats := h.Results["a"].Get(); stats.All != 2 || stats.Fail != 1 {
		t.Fatalf("ping stats = %+v", stats)
	}
}

func TestHealthPingCancelInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, snapshot := WithDiagnostics(t.Context())
		parent, cancel := context.WithCancel(ctx)
		defer cancel()
		h := NewHealthPing(parent, nil, nil)
		defer h.StopScheduler()
		original := tagged.Dialer
		defer func() { tagged.Dialer = original }()
		entered := make(chan struct{})
		tagged.Dialer = func(ctx context.Context, _ routing.Dispatcher, _ net.Destination, _ string) (net.Conn, error) {
			close(entered)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		done := make(chan error, 1)
		go func() { done <- h.Check([]string{"blocked"}) }()
		<-entered
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		want := DiagnosticSnapshot{Rounds: 1, CanceledRounds: 1, CanceledPings: 1}
		if got := snapshot(); got != want || len(h.Results) != 0 {
			t.Fatalf("canceled ping = %+v, want %+v and no cached result", got, want)
		}
	})
}

func TestHealthPingRoundOwnership(t *testing.T) {
	h := NewHealthPing(t.Context(), nil, nil)
	defer h.StopScheduler()
	h.PutResult("live", time.Millisecond)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	h.cleanup(&pingWindow{ctx: ctx}, []string{"stale"})
	h.putResult(&pingWindow{ctx: ctx}, "stale", rttFailed)
	o := &Observer{hp: h}
	got := o.createResult()
	if len(got) != 1 || !got[0].Alive || got[0].HealthPing.All != 1 || got[0].Delay != 1 {
		t.Fatal("cancelled round changed current samples")
	}
	h.Cleanup(nil)
	if len(o.createResult()) != 0 {
		t.Fatal("current cleanup did not remove old samples")
	}
}

func TestInitialCheckRespectsEmptySelection(t *testing.T) {
	ctx, snapshot := WithDiagnostics(t.Context())
	h := NewHealthPing(ctx, nil, &HealthPingConfig{Destination: "bad%url"})
	defer h.StopScheduler()
	window := &pingWindow{ctx: ctx}
	started, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		h.runRound(window, func() ([]string, error) {
			close(started)
			<-release
			return []string{"removed"}, nil
		}, 0, 1)
	}()
	<-started
	h.runRound(window, func() ([]string, error) { return nil, nil }, time.Second, 1)
	close(release)
	<-done
	want := DiagnosticSnapshot{Rounds: 2, EmptyRounds: 1, CanceledRounds: 1, CanceledPings: 1}
	if got := snapshot(); got != want || len(h.Results) != 0 {
		t.Fatalf("late initial check = %+v, want %+v and an empty cache", got, want)
	}
}

func TestHealthPingSchedulerLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := NewHealthPing(t.Context(), nil, nil)
		var calls atomic.Int32
		selector := func() ([]string, error) {
			calls.Add(1)
			return nil, nil
		}
		var starters sync.WaitGroup
		for range 4 {
			starters.Go(func() { h.StartScheduler(selector) })
		}
		starters.Wait()
		synctest.Wait()
		if calls.Load() != 2 {
			t.Fatal("expected just one initial and one scheduled check")
		}
		h.StopScheduler()
		h.StartScheduler(selector)
		synctest.Wait()
		if calls.Load() != 2 || h.ctx.Err() == nil {
			t.Fatal("stopped scheduler restarted")
		}
	})
}

func TestHealthPingBoundaries(t *testing.T) {
	for _, capacity := range []int{-1, 0, 1} {
		r := NewHealthPingResult(capacity, time.Hour)
		if r.GetWithCache().All != 0 {
			t.Fatal("empty cache reported a sample")
		}
		r.Put(time.Second)
		if r.GetWithCache().All != max(0, capacity) {
			t.Fatal("unexpected sample count")
		}
		r.Put(rttFailed)
		if r.GetWithCache().Fail != max(0, capacity) {
			t.Fatal("cache retained an overwritten sample")
		}
	}
	if samplingPeriod(math.MaxInt64, 2) != math.MaxInt64 || samplingPeriod(time.Second, 3) != 3*time.Second {
		t.Fatal("incorrect sampling period")
	}
	h := NewHealthPing(t.Context(), nil, nil)
	h.doCheck(&pingWindow{ctx: t.Context()}, []string{"a", "b"}, 0, math.MaxInt)
	h.StopScheduler()
	if h.ctx.Err() == nil {
		t.Fatal("stop before start did not cancel manual probes")
	}
}
