package burst

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type pingTransport func(*http.Request) (*http.Response, error)

func (f pingTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type pingBody struct {
	err    error
	closed int
	read   bool
}

func (b *pingBody) Read([]byte) (int, error) { b.read = true; return 0, b.err }
func (b *pingBody) Close() error             { b.closed++; return nil }

func TestPingResponseClosed(t *testing.T) {
	for _, tc := range []struct {
		method  string
		readErr error
		failed  bool
	}{
		{http.MethodGet, errors.New("read failure"), true},
		{http.MethodGet, io.EOF, false},
		{http.MethodHead, errors.New("unexpected read"), false},
	} {
		body := &pingBody{err: tc.readErr}
		client := &pingClient{destination: "https://test.invalid", httpClient: &http.Client{
			Transport: pingTransport(func(req *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusOK, Body: body}, nil
			}),
		}}
		delay, err := client.MeasureDelay(t.Context(), tc.method)
		if (err != nil) != tc.failed || (delay == rttFailed) != tc.failed || body.closed != 1 || body.read != (tc.method == http.MethodGet) {
			t.Fatal("wrong response handling")
		}
	}
}

func TestPingCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		client := &pingClient{destination: "https://test.invalid", httpClient: &http.Client{
			Transport: pingTransport(func(r *http.Request) (*http.Response, error) {
				cancel()
				<-r.Context().Done()
				return nil, r.Context().Err()
			}),
		}}
		delay, err := client.MeasureDelay(ctx, http.MethodHead)
		if delay != rttFailed || !errors.Is(err, context.Canceled) {
			t.Fatal("round cancellation did not reach request")
		}
	})
}

func TestHealthSchedulerRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := NewHealthPing(t.Context(), nil, nil)
		var calls atomic.Int32
		selector := func() ([]string, error) { calls.Add(1); return nil, nil }
		period := h.Settings.Interval * time.Duration(h.Settings.SamplingCount)
		for run := int32(1); run <= 2; run++ {
			h.StartScheduler(selector)
			h.StartScheduler(selector)
			synctest.Wait()
			<-time.After(period)
			synctest.Wait()
			h.StopScheduler()
			h.StopScheduler()
			<-time.After(period)
			synctest.Wait()
			if calls.Load() != run*3 {
				t.Fatal("expected one initial check and two sampling windows per run")
			}
		}
	})
}

func TestCanceledRoundCannotChangeResults(t *testing.T) {
	h := NewHealthPing(t.Context(), nil, nil)
	h.PutResult("current", time.Millisecond)
	stale, cancel := context.WithCancel(t.Context())
	cancel()
	h.putResult(stale, "old", time.Second)
	h.cleanup(stale, []string{"old"})
	if len(h.Results) != 1 || h.Results["current"] == nil {
		t.Fatal("retired round changed current results")
	}
	h.Cleanup(nil)
	if len(h.Results) != 0 {
		t.Fatal("active cleanup failed")
	}
}

func TestHealthPingExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := NewHealthPing(t.Context(), nil, nil)
		r := NewHealthPingResult(3, time.Minute)
		h.Results = map[string]*HealthPingRTTS{"test": r}
		o := &Observer{hp: h}
		check := func(all, fail int, average time.Duration) {
			t.Helper()
			got := r.GetWithCache()
			if got.All != all || got.Fail != fail || got.Average != average || *got != *r.Get() {
				t.Fatal("stale health cache")
			}
			status := o.createResult()[0]
			if status.Alive != (all > fail) || status.Delay != average.Milliseconds() || status.HealthPing.All != int64(all) || status.HealthPing.Fail != int64(fail) {
				t.Fatal("inconsistent health snapshot")
			}
		}
		check(0, 0, 0)
		r.Put(time.Millisecond)
		check(1, 0, time.Millisecond)
		r.Put(3 * time.Millisecond)
		check(2, 0, 2*time.Millisecond)
		<-time.After(time.Second)
		r.Put(rttFailed)
		check(3, 1, 2*time.Millisecond)
		<-time.After(59 * time.Second)
		check(3, 1, 2*time.Millisecond)
		<-time.After(time.Nanosecond)
		check(1, 1, 0)
		<-time.After(time.Second)
		check(0, 0, 0)
	})
}

func TestHealthCheckFirstRunLifetime(t *testing.T) {
	h := NewHealthPing(t.Context(), nil, &HealthPingConfig{Destination: "://invalid"})
	first := h.runCtx
	h.StartScheduler(func() ([]string, error) { return nil, nil })
	h.StopScheduler()
	if first.Err() == nil {
		t.Fatal("pre-start check context outlived scheduler")
	}
	if err := h.Check([]string{"stopped"}); err != nil || len(h.Results) != 0 {
		t.Fatal("check after stop recorded a sample")
	}
}

func TestCancelPendingHealthChecks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := NewHealthPing(t.Context(), nil, &HealthPingConfig{Destination: "://invalid"})
		defer h.StopScheduler()
		ctx, cancel := context.WithCancel(t.Context())
		stopped := make(chan struct{})
		start := time.Now()
		go func() {
			h.doCheck(ctx, []string{"old"}, time.Hour, 3)
			close(stopped)
		}()
		synctest.Wait()
		cancel()
		<-stopped
		if !time.Now().Equal(start) || len(h.Results) != 0 {
			t.Fatal("retired timer ran after cancellation")
		}
	})
}
