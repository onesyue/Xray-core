package router

import "sync"

// OverrideSnapshot reports override and configuration state without exposing
// tags or running the outbound selector or strategy.
type OverrideSnapshot struct {
	Active      bool
	HasFallback bool
	Selectors   int
}

// OverrideSnapshot reads one published balancer, even during a rule reload.
func (r *Router) OverrideSnapshot(tag string) (OverrideSnapshot, error) {
	b, err := r.lookupBalancer(tag)
	if err != nil {
		return OverrideSnapshot{}, err
	}
	return OverrideSnapshot{
		Active:      b.override.Get() != "",
		HasFallback: b.fallbackTag != "",
		Selectors:   len(b.selectors),
	}, nil
}

type override struct {
	access sync.RWMutex
	target string
}

func (o *override) Get() string {
	o.access.RLock()
	defer o.access.RUnlock()
	return o.target
}

// Put replaces the target. An empty target restores strategy selection.
func (o *override) Put(target string) {
	o.access.Lock()
	defer o.access.Unlock()
	o.target = target
}

func (o *override) Clear() {
	o.Put("")
}
