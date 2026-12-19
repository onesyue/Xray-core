package dispatcher

import "sync/atomic"

// Diagnostics counts sniff attempts and routing decisions for one dispatcher.
// It contains no tags, destinations or user identifiers. Successful routing
// means a handler was selected, not that the connection succeeded.
type Diagnostics struct {
	SniffMatched, SniffMissed uint64
	Forced, Routed, Default   uint64
	Unavailable, Canceled     uint64
}

type dispatchCounters struct {
	sniffMatched, sniffMissed atomic.Uint64
	forced, routed, fallback  atomic.Uint64
	unavailable, canceled     atomic.Uint64
}

// Diagnostics returns independently sampled cumulative counters.
func (d *DefaultDispatcher) Diagnostics() Diagnostics {
	c := &d.counters
	return Diagnostics{
		SniffMatched: c.sniffMatched.Load(), SniffMissed: c.sniffMissed.Load(),
		Forced: c.forced.Load(), Routed: c.routed.Load(), Default: c.fallback.Load(),
		Unavailable: c.unavailable.Load(), Canceled: c.canceled.Load(),
	}
}
