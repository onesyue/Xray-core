package drain_test

import (
	"errors"
	"io"
	"math"
	"strings"
	"testing"

	"github.com/xtls/xray-core/common/drain"
)

func TestInvalidDrainSizes(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		foundation, base, random int
	}{
		{"negative foundation", -1, 1, 1},
		{"zero base", 0, 0, 1},
		{"negative base", 0, -1, 1},
		{"zero random", 0, 1, 0},
		{"negative random", 0, 1, -1},
		{"base overflow", math.MaxInt, 2, 1},
		{"random overflow", math.MaxInt - 1, 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, err := drain.NewBehaviorSeedLimitedDrainer(1, tc.foundation, tc.base, tc.random)
			if err == nil || d != nil {
				t.Fatalf("constructor returned %v, %v for invalid sizes", d, err)
			}
		})
	}
}

func TestAcknowledgeReceive(t *testing.T) {
	for _, tc := range []struct {
		name                string
		initial, size, want int
	}{
		{"negative", 3, -1, 3},
		{"zero", 3, 0, 3},
		{"partial", 3, 1, 2},
		{"exact", 3, 3, 0},
		{"excess", 3, math.MaxInt, 0},
		{"exhausted", 0, 1, 0},
		{"negative balance", math.MinInt, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := &drain.BehaviorSeedLimitedDrainer{DrainSize: tc.initial}
			d.AcknowledgeReceive(tc.size)
			if d.DrainSize != tc.want {
				t.Fatalf("remaining bytes = %d, want %d", d.DrainSize, tc.want)
			}
		})
	}
}

func TestDrainBehavior(t *testing.T) {
	d, err := drain.NewBehaviorSeedLimitedDrainer(1, 3, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	d.AcknowledgeReceive(1)
	r := strings.NewReader("abc")
	if err := d.Drain(r); err == nil || !strings.Contains(err.Error(), "drained connection") || r.Len() != 1 {
		t.Fatalf("drain returned %v with %d bytes left", err, r.Len())
	}
	if err := d.Drain(r); !errors.Is(err, io.EOF) {
		t.Fatalf("short drain error = %v, want wrapped EOF", err)
	}

	empty, err := drain.NewBehaviorSeedLimitedDrainer(1, 0, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, noRead := range []drain.Drainer{empty, &drain.BehaviorSeedLimitedDrainer{DrainSize: -1}} {
		r := strings.NewReader("x")
		if err := drain.WithError(noRead, r, io.ErrUnexpectedEOF); err != io.ErrUnexpectedEOF || r.Len() != 1 {
			t.Fatalf("inactive drain returned %v with %d bytes left", err, r.Len())
		}
	}
}
