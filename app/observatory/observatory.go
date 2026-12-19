package observatory

import (
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"
)

// SortedSnapshot returns an independent diagnostic view in outbound tag order.
// Equal tags retain their input order. Routing must use the original result,
// since the order can decide which equally fast outbound is selected.
func (r *ObservationResult) SortedSnapshot() *ObservationResult {
	if r == nil {
		return nil
	}
	snapshot := proto.CloneOf(r)
	slices.SortStableFunc(snapshot.Status, func(a, b *OutboundStatus) int {
		return strings.Compare(a.GetOutboundTag(), b.GetOutboundTag())
	})
	return snapshot
}
