package drain_test

import (
	"math"
	"strings"
	"testing"

	"github.com/xtls/xray-core/common/drain"
)

func TestDrainerBounds(t *testing.T) {
	for _, tt := range []struct {
		name                     string
		foundation, base, random int
	}{
		{"negative foundation", -1, 1, 1},
		{"zero base", 0, 0, 1},
		{"negative base", 0, -1, 1},
		{"zero random", 0, 1, 0},
		{"negative random", 0, 1, -1},
		{"overflow", math.MaxInt, 2, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if d, err := drain.NewBehaviorSeedLimitedDrainer(1, tt.foundation, tt.base, tt.random); err == nil || d != nil {
				t.Fatalf("invalid bounds returned (%v, %v)", d, err)
			}
		})
	}
}

func TestNonPositiveDrain(t *testing.T) {
	zero, err := drain.NewBehaviorSeedLimitedDrainer(1, 0, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range []drain.Drainer{zero, &drain.BehaviorSeedLimitedDrainer{DrainSize: -1}} {
		r := strings.NewReader("abc")
		if err := d.Drain(r); err != nil || r.Len() != 3 {
			t.Errorf("Drain returned %v with %d bytes left", err, r.Len())
		}
	}
}

func TestAcknowledgeReceive(t *testing.T) {
	d := &drain.BehaviorSeedLimitedDrainer{DrainSize: 5}
	d.AcknowledgeReceive(0)
	d.AcknowledgeReceive(-1)
	d.AcknowledgeReceive(2)
	if d.DrainSize != 3 {
		t.Errorf("remaining = %d, want 3", d.DrainSize)
	}
	d.AcknowledgeReceive(math.MaxInt)
	d.AcknowledgeReceive(math.MaxInt)
	if d.DrainSize != 0 {
		t.Errorf("remaining after excess acknowledgements = %d, want 0", d.DrainSize)
	}
	d.DrainSize = math.MinInt
	d.AcknowledgeReceive(1)
	if d.DrainSize != 0 {
		t.Errorf("negative budget wrapped to %d", d.DrainSize)
	}
}
