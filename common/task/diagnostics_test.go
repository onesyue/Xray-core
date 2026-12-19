package task

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestPeriodicSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var d PeriodicDiagnostics
		p := &Periodic{Interval: time.Second, Execute: func() error {
			if got := d.Snapshot(); got.LastLag != 0 {
				t.Errorf("execution time counted as lag: %+v", got)
			}
			time.Sleep(100 * time.Millisecond)
			return nil
		}}
		if err := p.StartWithDiagnostics(&d); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2500 * time.Millisecond)
		p.Close()
		time.Sleep(time.Hour)
		if err := p.StartWithDiagnostics(&d); err != nil {
			t.Fatal(err)
		}
		p.Close()
		if got := d.Snapshot(); got != (PeriodicSnapshot{Runs: 4}) {
			t.Fatalf("restart counted idle time: %+v", got)
		}
		if err := p.Start(); err != nil {
			t.Fatal(err)
		}
		p.Close()
		if got := d.Snapshot(); got.Runs != 4 {
			t.Fatal("ordinary Start collected diagnostics")
		}
	})
}

func TestPeriodicLag(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var d PeriodicDiagnostics
		var wg sync.WaitGroup
		for range 16 {
			wg.Go(func() {
				d.record(time.Now().Add(-time.Second))
				if got := d.Snapshot(); got.MaxLag < got.LastLag {
					t.Errorf("inconsistent lag: %+v", got)
				}
			})
		}
		wg.Wait()
		d.record(time.Now().Add(-time.Millisecond))
		want := PeriodicSnapshot{Runs: 17, LastLag: time.Millisecond, MaxLag: time.Second}
		if got := d.Snapshot(); got != want {
			t.Fatalf("snapshot = %+v, want %+v", got, want)
		}
	})
}
