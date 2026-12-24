//go:build !wasm && !openbsd
// +build !wasm,!openbsd

package buf

import "testing"

func TestAllocStrategyAcceleratedRampAndShrink(t *testing.T) {
	s := allocStrategy{current: 1}
	if got := s.Current(); got != 1 {
		t.Fatalf("initial Current() = %d, want 1", got)
	}

	// Full-batch ramp: 1 -> 4 -> 8 -> 16 -> 16 (128 KiB ceiling in 3 steps).
	s.Adjust(1)
	if got := s.Current(); got != 4 {
		t.Fatalf("after 1st full read: Current() = %d, want 4", got)
	}
	s.Adjust(4)
	if got := s.Current(); got != 8 {
		t.Fatalf("after 2nd full read: Current() = %d, want 8", got)
	}
	s.Adjust(8)
	if got := s.Current(); got != 16 {
		t.Fatalf("after 3rd full read: Current() = %d, want 16", got)
	}
	s.Adjust(16)
	if got := s.Current(); got != 16 {
		t.Fatalf("after ceiling full read: Current() = %d, want 16", got)
	}

	// Partial-batch shrink and subsequent ramp.
	s.Adjust(3)
	if got := s.Current(); got != 3 {
		t.Fatalf("after partial read of 3: Current() = %d, want 3", got)
	}
	s.Adjust(3)
	if got := s.Current(); got != 6 {
		t.Fatalf("after full read of 3: Current() = %d, want 6", got)
	}
	s.Adjust(6)
	if got := s.Current(); got != 12 {
		t.Fatalf("after full read of 6: Current() = %d, want 12", got)
	}
	s.Adjust(12)
	if got := s.Current(); got != 16 {
		t.Fatalf("after full read of 12: Current() = %d, want 16", got)
	}

	// Shrink back to 1 (or 0 clamped to 1) and verify fast re-ramp to 4.
	s.Adjust(0)
	if got := s.Current(); got != 1 {
		t.Fatalf("after Adjust(0): Current() = %d, want 1", got)
	}
	s.Adjust(1)
	if got := s.Current(); got != 4 {
		t.Fatalf("after re-ramp from 1: Current() = %d, want 4", got)
	}

	var zero allocStrategy
	zero.Adjust(0)
	if got := zero.Current(); got != 1 {
		t.Fatalf("zero.Adjust(0): Current() = %d, want 1", got)
	}
}
