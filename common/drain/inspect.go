package drain

// Behavior describes what the next call to Drain will do.
type Behavior struct {
	// Limited distinguishes a size-limited drainer from a no-op drainer
	// even when all bytes have already been acknowledged.
	Limited        bool
	RemainingBytes int
}

// Inspect returns a snapshot of a built-in drainer without reading or
// acknowledging bytes. It returns false for nil or unknown drainers.
// Callers must serialize inspection with changes to the drain size.
func Inspect(d Drainer) (Behavior, bool) {
	switch d := d.(type) {
	case *BehaviorSeedLimitedDrainer:
		if d != nil {
			return Behavior{Limited: true, RemainingBytes: max(0, d.DrainSize)}, true
		}
	case NopDrainer:
		return Behavior{}, true
	case *NopDrainer:
		return Behavior{}, d != nil
	}
	return Behavior{}, false
}
