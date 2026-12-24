package reverse

// BridgeSnapshot counts workers across bridges. Closed takes precedence over
// the last control state. Uninitialized workers and future states are unknown.
type BridgeSnapshot struct {
	Active, Draining, Closed, Unknown int
}

// DiagnosticSnapshot reads only local state and never contacts a peer.
func (r *Reverse) DiagnosticSnapshot(enabled bool) (s BridgeSnapshot) {
	if !enabled || r == nil {
		return s
	}
	for _, b := range r.bridges {
		if b == nil {
			continue
		}
		b.mu.Lock()
		for _, w := range b.workers {
			if w == nil || w.Worker == nil {
				s.Unknown++
				continue
			}
			w.mu.RLock()
			switch {
			case w.Closed():
				s.Closed++
			case w.State == Control_ACTIVE:
				s.Active++
			case w.State == Control_DRAIN:
				s.Draining++
			default:
				s.Unknown++
			}
			w.mu.RUnlock()
		}
		b.mu.Unlock()
	}
	return s
}
