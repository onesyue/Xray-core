package observatory

import (
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/features/outbound"
)

func TestObservationIsolated(t *testing.T) {
	o := &Observer{status: []*OutboundStatus{
		{OutboundTag: "z", Alive: true, HealthPing: &HealthPingMeasurementResult{All: 3}},
		{OutboundTag: "a"},
	}}
	msg, err := o.GetObservation(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	got := msg.(*ObservationResult).Status
	if got[0].OutboundTag != "z" {
		t.Fatal("changed routing order")
	}
	got[0].HealthPing.All = 9
	got[0].Alive = false
	got[1] = nil
	if o.status[0].HealthPing.All != 3 || !o.status[0].Alive || o.status[1] == nil {
		t.Fatal("caller mutated live status")
	}
}

func TestConcurrentObservation(t *testing.T) {
	o := new(Observer)
	o.updateStatusForResult("one", &ProbeResult{Alive: true, Delay: 7})
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 64 {
			o.updateStatusForResult("one", &ProbeResult{LastErrorReason: "failed"})
			o.updateStatusForResult("two", &ProbeResult{})
			o.clearRemovedOutbounds([]string{"one"})
			o.updateStatusForResult("one", &ProbeResult{Alive: true, Delay: 7})
		}
	})
	for range 64 {
		msg, err := o.GetObservation(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		first := msg.(*ObservationResult).Status[0]
		if first.Alive != (first.Delay == 7) || first.Alive != (first.LastErrorReason == "") {
			t.Fatal("inconsistent observation")
		}
	}
	wg.Wait()
}

type probeSelector struct {
	outbound.Manager
	tags     []string
	calls    atomic.Int32
	selected chan struct{}
}

func (s *probeSelector) Select([]string) []string {
	s.calls.Add(1)
	if s.selected != nil {
		close(s.selected)
	}
	return slices.Clone(s.tags)
}

func TestObserverEmptySelectionShutdown(t *testing.T) {
	// Empty selections start the process-wide asynchronous logger. Use an
	// explicit handshake instead of running that logger on a virtual clock.
	selector := &probeSelector{selected: make(chan struct{})}
	o := &Observer{ctx: t.Context(), ohm: selector, config: &Config{SubjectSelector: []string{"test"}}}
	if err := o.Start(); err != nil {
		t.Fatal(err)
	}
	<-selector.selected
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestObserverSchedulerShutdown(t *testing.T) {
	for _, tc := range []struct {
		tags     []string
		parallel bool
		count    int
	}{
		{[]string{"b", "a"}, false, 1},
		{[]string{"b", "a"}, true, 2},
	} {
		synctest.Test(t, func(t *testing.T) {
			selector := &probeSelector{tags: tc.tags}
			o := &Observer{ctx: t.Context(), ohm: selector, config: &Config{
				SubjectSelector: []string{"test"}, ProbeUrl: "://invalid", ProbeInterval: int64(time.Hour), EnableConcurrency: tc.parallel,
			}}
			for run := 1; run <= 2; run++ {
				if err := o.Start(); err != nil {
					t.Fatal(err)
				}
				if err := o.Start(); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if err := o.Close(); err != nil {
					t.Fatal(err)
				}
				if err := o.Close(); err != nil {
					t.Fatal(err)
				}
				if int(selector.calls.Load()) != run || len(o.status) != tc.count {
					t.Fatal("unexpected probe schedule")
				}
				for _, status := range o.status {
					if status.Alive || status.LastErrorReason == "" || strings.Contains(status.LastErrorReason, "://invalid") {
						t.Fatal("invalid probe URL was not safely rejected")
					}
				}
				if !tc.parallel && tc.count > 0 && o.status[0].OutboundTag != "a" {
					t.Fatal("serial probe order changed")
				}
			}
		})
	}
}

func TestConcurrentProbeErrors(t *testing.T) {
	c := newErrorCollector()
	first := c.UnderlyingError().Error()
	c.SubmitError(errors.New("initial"))
	saved := c.UnderlyingError()
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			c.SubmitError(errors.New("later"))
			_ = c.UnderlyingError().Error()
		})
	}
	wg.Wait()
	if !strings.Contains(saved.Error(), "initial") || first == saved.Error() || !strings.Contains(c.UnderlyingError().Error(), "later") {
		t.Fatal("probe failure was mutated after publication")
	}
}
