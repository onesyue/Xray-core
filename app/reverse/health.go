package reverse

// PortalHealth describes the workers registered with a portal. Closed, Full
// and WithCapacity partition Workers. WithCapacity includes draining workers
// that may still serve as a fallback. ActiveConnections includes control streams.
type PortalHealth struct {
	Tag               string
	Workers           int
	Closed            int
	Full              int
	WithCapacity      int
	ActiveConnections uint64
}

// HealthSnapshot samples worker counters without picking a worker or removing
// closed entries. Individual workers can change state during the sample.
func (p *Portal) HealthSnapshot() PortalHealth {
	h := PortalHealth{Tag: p.tag}
	if p.picker == nil {
		return h
	}
	p.picker.access.Lock()
	defer p.picker.access.Unlock()

	h.Workers = len(p.picker.workers)
	for _, w := range p.picker.workers {
		switch {
		case w.Closed():
			h.Closed++
		case w.IsFull():
			h.Full++
		default:
			h.WithCapacity++
		}
		h.ActiveConnections += uint64(w.client.ActiveConnections())
	}
	return h
}

// PortalHealth returns a detached snapshot per portal in configuration order.
// Call it after Init has completed.
func (r *Reverse) PortalHealth() []PortalHealth {
	health := make([]PortalHealth, len(r.portals))
	for i, p := range r.portals {
		health[i] = p.HealthSnapshot()
	}
	return health
}
