package observatory

import (
	"testing"

	"google.golang.org/protobuf/proto"
)

func TestProbeDiagnosticSnapshot(t *testing.T) {
	r := &ObservationResult{Status: []*OutboundStatus{
		nil,
		{},
		{Alive: true, OutboundTag: "sample"},
		{LastTryTime: 1},
		{HealthPing: &HealthPingMeasurementResult{}},
		{HealthPing: &HealthPingMeasurementResult{All: 2, Fail: 2}},
		{Alive: true, HealthPing: &HealthPingMeasurementResult{All: 2, Fail: 1}},
	}}
	before := proto.Clone(r)
	if r.DiagnosticSnapshot(false) != (ProbeSnapshot{}) || (*ObservationResult)(nil).DiagnosticSnapshot(true) != (ProbeSnapshot{}) {
		t.Fatal("disabled or missing observations produced counters")
	}
	if got := r.DiagnosticSnapshot(true); got != (ProbeSnapshot{Alive: 2, Failed: 2, Unknown: 3}) {
		t.Fatalf("unexpected counts: %+v", got)
	}
	if !proto.Equal(before, r) {
		t.Fatal("snapshot changed observations")
	}
}
