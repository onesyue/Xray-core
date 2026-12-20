package drain_test

import (
	"testing"

	"github.com/xtls/xray-core/common/drain"
)

func TestInspect(t *testing.T) {
	d, err := drain.NewBehaviorSeedLimitedDrainer(1, 3, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	before, ok := drain.Inspect(d)
	if !ok || !before.Limited || before.RemainingBytes != 3 {
		t.Fatalf("initial behavior = %+v, %v", before, ok)
	}
	d.AcknowledgeReceive(1)
	if got, ok := drain.Inspect(d); !ok || !got.Limited || got.RemainingBytes != 2 {
		t.Fatalf("after acknowledgement = %+v, %v", got, ok)
	}
	d.AcknowledgeReceive(2)
	if got, ok := drain.Inspect(d); !ok || !got.Limited || got.RemainingBytes != 0 {
		t.Fatalf("after exhaustion = %+v, %v", got, ok)
	}
}

func TestInspectDrainerTypes(t *testing.T) {
	// Invoking either method on this unknown drainer would panic.
	type custom struct{ drain.Drainer }
	for _, tc := range []struct {
		name string
		d    drain.Drainer
		want drain.Behavior
		ok   bool
	}{
		{"no-op", drain.NewNopDrainer(), drain.Behavior{}, true},
		{"no-op value", drain.NopDrainer{}, drain.Behavior{}, true},
		{"negative size", &drain.BehaviorSeedLimitedDrainer{DrainSize: -1}, drain.Behavior{Limited: true}, true},
		{"nil", nil, drain.Behavior{}, false},
		{"nil limited", (*drain.BehaviorSeedLimitedDrainer)(nil), drain.Behavior{}, false},
		{"nil no-op", (*drain.NopDrainer)(nil), drain.Behavior{}, false},
		{"unknown", custom{}, drain.Behavior{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, ok := drain.Inspect(tc.d); got != tc.want || ok != tc.ok {
				t.Fatalf("Inspect = %+v, %v, want %+v, %v", got, ok, tc.want, tc.ok)
			}
		})
	}
}
