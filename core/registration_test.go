package core

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/xtls/xray-core/common/serial"
)

type testFeature struct {
	start func() error
	close func()
}

func (*testFeature) Type() any { return (**testFeature)(nil) }
func (f *testFeature) Start() error {
	if f.start != nil {
		return f.start()
	}
	return nil
}

func (f *testFeature) Close() error {
	if f.close != nil {
		f.close()
	}
	return nil
}

func TestLiveFeatureRegistration(t *testing.T) {
	s := &Instance{ctx: context.Background()}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	var calls, starts, closes int
	f := &testFeature{
		start: func() error { starts++; return nil },
		close: func() { closes++ },
	}
	for _, optional := range []bool{false, true} {
		if err := s.RequireFeatures(func(got *testFeature) {
			if got != f || s.GetFeature(f.Type()) != f || starts != 1 {
				t.Error("callback observed incomplete registration")
			}
			calls++
		}, optional); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.AddFeature(f); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if calls != 2 || starts != 1 || closes != 1 {
		t.Fatalf("callbacks=%d starts=%d closes=%d", calls, starts, closes)
	}
}

func TestFeatureStartFailure(t *testing.T) {
	for _, name := range []string{"startup", "live"} {
		t.Run(name, func(t *testing.T) {
			s := &Instance{ctx: context.Background()}
			var closes int
			failure := errors.New("synthetic start failure")
			f := &testFeature{
				start: func() error { return failure },
				close: func() { closes++ },
			}
			if name == "live" {
				if err := s.Start(); err != nil {
					t.Fatal(err)
				}
				if !errors.Is(s.AddFeature(f), failure) || s.GetFeature(f.Type()) != nil || !s.IsRunning() {
					t.Error("failed live registration must leave the running registry unchanged")
				}
			} else {
				if err := s.AddFeature(f); err != nil {
					t.Fatal(err)
				}
				if !errors.Is(s.Start(), failure) || s.IsRunning() {
					t.Error("failed start left instance running")
				}
			}
			if closes != 1 {
				t.Fatal("failed feature was not cleaned up")
			}
			if err := s.Close(); err != nil || closes != 1 {
				t.Fatal("unexpected second cleanup")
			}
		})
	}
}

func TestConcurrentFeatureRegistration(t *testing.T) {
	s := new(Instance)
	const n = 32
	var wg sync.WaitGroup
	var resolved atomic.Int32
	gate := make(chan struct{})
	for range n {
		wg.Go(func() {
			<-gate
			f := new(testFeature)
			if err := s.RequireFeatures(func(*testFeature) {
				resolved.Add(1)
				_ = s.GetFeature(f.Type())
			}, false); err != nil {
				t.Error(err)
			}
			if err := s.AddFeature(f); err != nil {
				t.Error(err)
			}
		})
	}
	close(gate)
	wg.Wait()
	if resolved.Load() != n {
		t.Fatalf("callbacks=%d", resolved.Load())
	}
}

func TestInvalidFeatureInputs(t *testing.T) {
	s := new(Instance)
	if s.AddFeature(nil) == nil || s.AddFeature((*testFeature)(nil)) == nil {
		t.Fatal("nil feature accepted")
	}
	if s.RequireFeatures(nil, false) == nil || s.RequireFeatures((func())(nil), true) == nil || s.RequireFeatures(1, false) == nil {
		t.Fatal("invalid callback accepted")
	}
	if _, err := New(nil); err == nil {
		t.Error("nil config accepted")
	}
	var missingContext context.Context
	if _, err := NewWithContext(missingContext, &Config{}); err == nil {
		t.Error("nil context accepted")
	}
	if _, err := New(&Config{App: []*serial.TypedMessage{nil}}); err == nil {
		t.Error("nil application accepted")
	}
	if AddInboundHandler(s, &InboundHandlerConfig{}) == nil || AddOutboundHandler(s, &OutboundHandlerConfig{}) == nil {
		t.Error("missing manager accepted")
	}
	if _, err := CreateObject(nil, &struct{}{}); err == nil {
		t.Error("unknown object accepted")
	}
}

func TestFeatureSummaryAndCallbacks(t *testing.T) {
	s := new(Instance)
	if (*Instance)(nil).FeatureSummary() != (FeatureSummary{}) {
		t.Fatal("nil instance has state")
	}
	failure := errors.New("synthetic callback failure")
	if err := s.RequireFeatures(func(*testFeature) error { return failure }, false); err != nil {
		t.Fatal(err)
	}
	var called bool
	if err := s.RequireFeatures(func(*testFeature) { called = true }, true); err != nil {
		t.Fatal(err)
	}
	pending := s.FeatureSummary()
	if pending != (FeatureSummary{PendingRequired: 1, PendingOptional: 1}) {
		t.Fatal("unexpected pending counts")
	}
	if err := s.AddFeature(new(testFeature)); err != failure || !called {
		t.Fatal("callback error was lost or later callback skipped")
	}
	if s.FeatureSummary() != (FeatureSummary{Registered: 1}) || pending.PendingOptional != 1 {
		t.Fatal("unexpected registration snapshot")
	}
}

func TestFeatureAddedDuringStartup(t *testing.T) {
	s := &Instance{ctx: context.Background()}
	var starts, closes int
	f := &testFeature{start: func() error {
		if s.IsRunning() {
			t.Error("startup reported complete before hooks finished")
		}
		return s.AddFeature(&testFeature{
			start: func() error { starts++; return nil },
			close: func() { closes++ },
		})
	}}
	if err := s.AddFeature(f); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
	}
	if starts != 1 || s.FeatureSummary() != (FeatureSummary{Registered: 2, Running: true}) {
		t.Fatal("incomplete startup or duplicate start")
	}
	if err := s.Close(); err != nil || closes != 1 || s.FeatureSummary() != (FeatureSummary{Registered: 2, Closed: true}) {
		t.Fatal("incomplete shutdown")
	}
	if s.AddFeature(new(testFeature)) == nil {
		t.Fatal("accepted feature after shutdown")
	}
}

func TestCloseDuringLiveStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &Instance{running: true}
		release := make(chan struct{})
		done := make(chan error, 1)
		closed := make(chan error, 1)
		var cleaned bool
		f := &testFeature{
			start: func() error { <-release; return nil },
			close: func() { cleaned = true },
		}
		go func() { done <- s.AddFeature(f) }()
		synctest.Wait()
		go func() { closed <- s.Close() }()
		synctest.Wait()
		if !s.FeatureSummary().Closed || len(closed) != 0 || cleaned {
			t.Fatal("shutdown did not wait for in-flight start")
		}
		close(release)
		if <-closed != nil || !cleaned || <-done == nil || s.GetFeature(f.Type()) != nil {
			t.Fatal("late feature leaked or published after shutdown")
		}
	})
}

type inspectingFeature struct {
	testFeature
	s *Instance
	t *testing.T
}

func (f *inspectingFeature) Type() any {
	if !f.s.mu.TryRLock() {
		f.t.Error("feature type queried under write lock")
	} else {
		f.s.mu.RUnlock()
		_ = f.s.FeatureSummary()
	}
	return (**inspectingFeature)(nil)
}

func TestFeatureTypeOutsideRegistryLock(t *testing.T) {
	s := new(Instance)
	f := &inspectingFeature{s: s, t: t}
	for range 2 {
		if err := s.AddFeature(f); err != nil {
			t.Fatal(err)
		}
		if err := s.RequireFeatures(func(*inspectingFeature) {}, false); err != nil {
			t.Fatal(err)
		}
		f = &inspectingFeature{s: s, t: t}
	}
	if s.GetFeature(f.Type()) != s.features[0] {
		t.Error("first registration lost precedence")
	}
}

func TestFailedConstructionClosesRegisteredFeatures(t *testing.T) {
	s := &Instance{ctx: context.Background()}
	var closes int
	if err := s.AddFeature(&testFeature{close: func() { closes++ }}); err != nil {
		t.Fatal(err)
	}
	if err := initInstanceWithConfig(&Config{App: []*serial.TypedMessage{nil}}, s); err == nil || closes != 1 {
		t.Fatal("failed construction left registered resources open")
	}
}
