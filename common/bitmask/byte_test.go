package bitmask_test

import (
	"testing"

	. "github.com/xtls/xray-core/common/bitmask"
)

func TestBitmaskByte(t *testing.T) {
	b := Byte(0)
	b.Set(Byte(1))
	if !b.Has(1) {
		t.Fatal("expected ", b, " to contain 1, but actually not")
	}

	b.Set(Byte(2))
	if !b.Has(2) {
		t.Fatal("expected ", b, " to contain 2, but actually not")
	}
	if !b.Has(1) {
		t.Fatal("expected ", b, " to contain 1, but actually not")
	}

	b.Clear(Byte(1))
	if !b.Has(2) {
		t.Fatal("expected ", b, " to contain 2, but actually not")
	}
	if b.Has(1) {
		t.Fatal("expected ", b, " to not contain 1, but actually did")
	}

	b.Toggle(Byte(2))
	if b.Has(2) {
		t.Fatal("expected ", b, " to not contain 2, but actually did")
	}
}

func TestByteEdgeTransitions(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		initial, mask         Byte
		has                   bool
		set, cleared, toggled Byte
	}{
		{"zero mask", 0xa5, 0x00, false, 0xa5, 0xa5, 0xa5},
		{"high bit", 0x7f, 0x80, false, 0xff, 0x7f, 0xff},
		{"partial overlap", 0x80, 0x81, true, 0x81, 0x00, 0x01},
		{"all bits", 0xff, 0xff, true, 0xff, 0x00, 0x00},
		{"empty byte", 0x00, 0xff, false, 0xff, 0x00, 0xff},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.initial.Has(tc.mask); got != tc.has {
				t.Errorf("Has(%#x) = %v, want %v", tc.mask, got, tc.has)
			}
			set, cleared, toggled := tc.initial, tc.initial, tc.initial
			set.Set(tc.mask)
			cleared.Clear(tc.mask)
			toggled.Toggle(tc.mask)
			if set != tc.set || cleared != tc.cleared || toggled != tc.toggled {
				t.Fatalf("Set, Clear, Toggle = %#x, %#x, %#x, want %#x, %#x, %#x",
					set, cleared, toggled, tc.set, tc.cleared, tc.toggled)
			}
			set.Set(tc.mask)
			cleared.Clear(tc.mask)
			toggled.Toggle(tc.mask)
			if set != tc.set || cleared != tc.cleared || toggled != tc.initial {
				t.Errorf("repeated Set, Clear, Toggle = %#x, %#x, %#x, want %#x, %#x, %#x",
					set, cleared, toggled, tc.set, tc.cleared, tc.initial)
			}
			set.Clear(tc.mask)
			cleared.Set(tc.mask)
			if set != tc.cleared || cleared != tc.set {
				t.Errorf("Set then Clear = %#x, Clear then Set = %#x, want %#x and %#x",
					set, cleared, tc.cleared, tc.set)
			}
		})
	}
}
