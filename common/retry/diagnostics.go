package retry

import "sync/atomic"

// Diagnostics contains process-wide retry counters. Exhaustions are grouped
// by attempts made: 0, 1, 2-3, 4-7, 8-15 and 16+. Canceled calls and predicate
// rejections do not contribute to either histogram.
type Diagnostics struct {
	OnExhaustions        [6]uint64
	OnContextExhaustions [6]uint64
	BackoffWaits         uint64 // positive delays, including On's final wait
	Canceled             uint64
}

type histogram [6]atomic.Uint64

func (h *histogram) record(attempts int) {
	bucket := 0
	for attempts > 0 && bucket < len(h)-1 {
		attempts >>= 1
		bucket++
	}
	h[bucket].Add(1)
}

var diagnostics struct {
	on, onContext   histogram
	waits, canceled atomic.Uint64
}

// SnapshotDiagnostics returns a detached copy. Each counter is read independently.
func SnapshotDiagnostics() Diagnostics {
	d := Diagnostics{BackoffWaits: diagnostics.waits.Load(), Canceled: diagnostics.canceled.Load()}
	for i := range d.OnExhaustions {
		d.OnExhaustions[i] = diagnostics.on[i].Load()
		d.OnContextExhaustions[i] = diagnostics.onContext[i].Load()
	}
	return d
}
