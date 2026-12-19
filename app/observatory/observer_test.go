package observatory

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/features/outbound"
)

func TestObserverUpdateStatusPrunesStaleOutbounds(t *testing.T) {
	observer := &Observer{
		status: []*OutboundStatus{
			{
				OutboundTag:     "keep",
				Alive:           true,
				Delay:           42,
				LastErrorReason: "",
				LastSeenTime:    111,
				LastTryTime:     222,
			},
			{
				OutboundTag:     "drop",
				Alive:           false,
				Delay:           99999999,
				LastErrorReason: "probe failed",
				LastSeenTime:    333,
				LastTryTime:     444,
			},
		},
	}

	observer.clearRemovedOutbounds(t.Context(), []string{"keep"})

	if len(observer.status) != 1 {
		t.Fatalf("expected 1 status after pruning, got %d", len(observer.status))
	}

	got := observer.status[0]
	if got.OutboundTag != "keep" {
		t.Fatalf("expected remaining status for keep, got %q", got.OutboundTag)
	}
	if !got.Alive {
		t.Fatal("expected remaining status to preserve Alive field")
	}
	if got.Delay != 42 {
		t.Fatalf("expected remaining status to preserve Delay, got %d", got.Delay)
	}
	if got.LastSeenTime != 111 {
		t.Fatalf("expected remaining status to preserve LastSeenTime, got %d", got.LastSeenTime)
	}
	if got.LastTryTime != 222 {
		t.Fatalf("expected remaining status to preserve LastTryTime, got %d", got.LastTryTime)
	}
}

func TestObserverUpdateStatusClearsWhenNoOutboundsRemain(t *testing.T) {
	observer := &Observer{
		status: []*OutboundStatus{
			{OutboundTag: "drop-1"},
			{OutboundTag: "drop-2"},
		},
	}

	observer.clearRemovedOutbounds(t.Context(), nil)

	if len(observer.status) != 0 {
		t.Fatalf("expected all statuses to be removed, got %d", len(observer.status))
	}
}

func TestObservationIsDetached(t *testing.T) {
	o := &Observer{status: []*OutboundStatus{{Alive: true, OutboundTag: "sample", HealthPing: &HealthPingMeasurementResult{All: 1}}}}
	msg, err := o.GetObservation(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	result := msg.(*ObservationResult)
	result.Status[0].HealthPing.All = 9
	o.updateStatusForResult(t.Context(), "sample", &ProbeResult{})
	if !result.Status[0].Alive || o.status[0].HealthPing.All != 1 {
		t.Fatal("returned result shares mutable state")
	}
	result.Status[0] = nil
	if o.status[0] == nil {
		t.Fatal("returned result shares the status slice")
	}
}

func TestProbeInvalidURL(t *testing.T) {
	o := &Observer{config: &Config{ProbeUrl: "%"}}
	r := o.probe(t.Context(), "sample")
	if r.Alive || r.LastErrorReason == "" {
		t.Fatal("invalid URL was not reported as a failed probe")
	}
}

func TestErrorCollectorKeepsPublishedReport(t *testing.T) {
	c := newErrorCollector()
	c.SubmitError(errors.New("first"))
	report := c.UnderlyingError()
	c.SubmitError(errors.New("second"))
	if !strings.Contains(report.Error(), "first") || !strings.Contains(c.UnderlyingError().Error(), "second") {
		t.Fatal("report overwritten")
	}
}

type probeSelector struct {
	outbound.Manager
	tags     []string
	calls    int
	selected chan struct{}
}

func (s *probeSelector) Select([]string) []string {
	s.calls++
	if s.selected != nil {
		close(s.selected)
	}
	return s.tags
}

func TestObserverStopsBetweenProbes(t *testing.T) {
	for _, tc := range []struct {
		name       string
		tags       []string
		concurrent bool
		want       int
	}{
		{"serial", []string{"a", "b"}, false, 1},
		{"concurrent", []string{"a", "b"}, true, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				selector := &probeSelector{tags: tc.tags}
				o := &Observer{ctx: t.Context(), ohm: selector, config: &Config{
					SubjectSelector: []string{"sample"}, ProbeInterval: int64(time.Hour), ProbeUrl: "%", EnableConcurrency: tc.concurrent,
				}}
				_ = o.Start()
				_ = o.Start()
				synctest.Wait()
				_ = o.Close()
				synctest.Wait()
				if selector.calls != 1 || len(o.status) != tc.want {
					t.Fatalf("selections %d, results %d", selector.calls, len(o.status))
				}
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				o.clearRemovedOutbounds(ctx, nil)
				o.updateStatusForResult(ctx, "stale", &ProbeResult{})
				if len(o.status) != tc.want {
					t.Fatal("stale probe changed results")
				}
			})
		})
	}
}

func TestObserverCancellationInterruptsInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		o := &Observer{ctx: ctx, ohm: &probeSelector{tags: []string{"sample"}}, config: &Config{
			ProbeInterval: int64(time.Hour), ProbeUrl: "%",
		}}
		finished := make(chan struct{})
		go func() {
			o.background(ctx)
			close(finished)
		}()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case <-finished:
		default:
			t.Fatal("observer still waiting for the interval")
		}
	})
}

func TestObserverCancellationWithEmptySelection(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := &probeSelector{selected: make(chan struct{})}
	o := &Observer{ctx: ctx, ohm: s, config: &Config{ProbeInterval: int64(time.Hour)}}
	finished := make(chan struct{})
	go func() {
		o.background(ctx)
		close(finished)
	}()
	<-s.selected
	cancel()
	<-finished
	if s.calls != 1 {
		t.Fatal("selection repeated after cancellation")
	}
}
