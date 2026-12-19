package platform

import (
	"errors"
	"runtime"
	"sync"
	"testing"
)

func TestConcurrentEnvReloads(t *testing.T) {
	var registry envReloadRegistry
	registry.register(nil)
	first, second := errors.New("first"), errors.New("second")
	// Deliberately ordinary state. The registry must serialize whole passes,
	// including calls to distinct handlers that access the same state.
	var calls int
	for _, failure := range []error{first, second} {
		initial := true
		registry.register(func() error {
			if initial {
				initial = false
				return nil
			}
			calls++
			runtime.Gosched()
			return failure
		})
	}

	const passes = 32
	var wg sync.WaitGroup
	for range passes {
		wg.Go(func() {
			err := registry.reload()
			if !errors.Is(err, first) || !errors.Is(err, second) {
				t.Error("reload lost a handler error")
			}
		})
	}
	wg.Wait()
	if calls != 2*passes {
		t.Errorf("got %d handler calls, want %d", calls, 2*passes)
	}
}

func TestEnvReloadDuringRegistration(t *testing.T) {
	var registry envReloadRegistry
	started, finish := make(chan struct{}), make(chan struct{})
	var calls int
	var wg sync.WaitGroup
	wg.Go(func() {
		registry.register(func() error {
			calls++
			if calls == 1 {
				close(started)
				<-finish
			}
			return nil
		})
	})
	<-started
	err := registry.reload()
	close(finish)
	wg.Wait()
	if err != nil || calls != 1 {
		t.Fatalf("reload saw an uninitialized handler: %d calls, %v", calls, err)
	}
	if err := registry.reload(); err != nil || calls != 2 {
		t.Fatalf("initialized handler: %d calls, %v", calls, err)
	}
}

func TestEnvReloadSnapshot(t *testing.T) {
	var registry envReloadRegistry
	var calls, nested int
	registry.register(func() error {
		calls++
		if calls == 2 {
			registry.register(func() error {
				nested++
				return nil
			})
		}
		return nil
	})
	for want := 1; want <= 2; want++ {
		if err := registry.reload(); err != nil || nested != want {
			t.Fatalf("nested handler called %d times, want %d, error %v", nested, want, err)
		}
	}
}
