package observatory

import "testing"

func TestSortedSnapshot(t *testing.T) {
	var missing *ObservationResult
	if missing.SortedSnapshot() != nil || len((&ObservationResult{}).SortedSnapshot().Status) != 0 {
		t.Fatal("unexpected empty snapshot")
	}
	source := &ObservationResult{Status: []*OutboundStatus{
		{OutboundTag: "z", Delay: 1, HealthPing: &HealthPingMeasurementResult{All: 3}},
		{OutboundTag: "a", Delay: 2},
		{OutboundTag: "a", Delay: 1},
	}}
	for range 2 {
		got := source.SortedSnapshot().Status
		if len(got) != 3 || got[0].OutboundTag != "a" || got[0].Delay != 2 || got[1].OutboundTag != "a" || got[1].Delay != 1 || got[2].OutboundTag != "z" {
			t.Fatal("unstable diagnostic order")
		}
		got[2].HealthPing.All = 0
		got[1].Delay = 7
		got[0] = nil
		if source.Status[0].OutboundTag != "z" || source.Status[0].HealthPing.All != 3 || source.Status[1] == nil || source.Status[2].Delay != 1 {
			t.Fatal("diagnostic view changed routing input")
		}
	}
}
