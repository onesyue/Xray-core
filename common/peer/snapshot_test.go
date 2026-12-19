package peer_test

import (
	"math"
	"slices"
	"testing"

	"github.com/xtls/xray-core/common/peer"
)

func TestSnapshotLatency(t *testing.T) {
	const high = math.MaxUint64
	for _, tt := range []struct {
		name    string
		samples []uint64
		want    peer.LatencySnapshot
	}{
		{"nil", nil, peer.LatencySnapshot{}},
		{"empty", []uint64{}, peer.LatencySnapshot{}},
		{"zero", []uint64{0}, peer.LatencySnapshot{Count: 1}},
		{"rounded down", []uint64{7, 2, 5}, peer.LatencySnapshot{Count: 3, Min: 2, Max: 7, Mean: 4}},
		{"large", []uint64{high, high}, peer.LatencySnapshot{Count: 2, Min: high, Max: high, Mean: high}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			before := slices.Clone(tt.samples)
			if got := peer.SnapshotLatency(tt.samples); got != tt.want {
				t.Errorf("got %+v, want %+v", got, tt.want)
			}
			if !slices.Equal(tt.samples, before) {
				t.Error("snapshot changed the samples")
			}
		})
	}
}
