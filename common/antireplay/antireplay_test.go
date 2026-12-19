package antireplay

import (
	"bufio"
	"crypto/rand"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func BenchmarkMapFilter(b *testing.B) {
	filter := NewMapFilter[[16]byte](120)
	var sample [16]byte
	reader := bufio.NewReader(rand.Reader)
	reader.Read(sample[:])
	b.ResetTimer()
	for range b.N {
		reader.Read(sample[:])
		filter.Check(sample)
	}
}

func TestMapFilter(t *testing.T) {
	filter := NewMapFilter[[16]byte](120)
	var sample [16]byte
	rand.Read(sample[:])
	filter.Check(sample)
	if filter.Check(sample) {
		t.Error("Unexpected true negative")
	}
	sample[0]++
	if !filter.Check(sample) {
		t.Error("Unexpected false positive")
	}
}

func TestMapFilterIntervalOverflow(t *testing.T) {
	f := NewMapFilter[int](1 << 55)
	if !f.Check(1) || f.Check(1) || f.Check(1) {
		t.Fatal("large interval expired immediately")
	}
}

func TestMapFilterSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		off := NewMapFilter[int](1)
		f := NewMapFilterWithDiagnostics[int](1)
		check := func(id int, want bool) {
			t.Helper()
			if off.Check(id) != want || f.Check(id) != want {
				t.Fatal("unexpected replay decision")
			}
		}
		check(1, true)
		<-time.After(time.Second - time.Nanosecond)
		check(1, false)
		<-time.After(time.Nanosecond)
		before := f.Snapshot()
		if before.Rotations != 0 || before.CurrentEntries != 1 {
			t.Fatal("snapshot rotated the filter")
		}
		check(1, false)
		check(2, true)
		s := f.Snapshot()
		want := ReplaySnapshot{Accepted: 2, Rejected: 2, Rotations: 1, CurrentEntries: 1, PreviousEntries: 1, PeakEntries: 2}
		if s != want || off.Snapshot() != (ReplaySnapshot{}) {
			t.Fatalf("unexpected first rotation: %+v", s)
		}
		s.Accepted++
		<-time.After(5 * time.Second)
		check(2, false) // Even after idle time the last active generation is retained.
		if s := f.Snapshot(); s.Accepted != 2 || s.PeakEntries != 2 || s.CurrentEntries != 0 || s.PreviousEntries != 1 || s.Rotations != 2 {
			t.Fatalf("unexpected second rotation: %+v", s)
		}
		check(1, true)
	})
}

func TestMapFilterConcurrentSnapshot(t *testing.T) {
	f := NewMapFilterWithDiagnostics[int](60)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			f.Check(1)
			if s := f.Snapshot(); s.Accepted != 1 || s.CurrentEntries != 1 {
				t.Error("inconsistent snapshot")
			}
		})
	}
	wg.Wait()
	if s := f.Snapshot(); s.Accepted != 1 || s.Rejected != 15 {
		t.Fatalf("unexpected concurrent counters: %+v", s)
	}
}
