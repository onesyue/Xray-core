package fakedns

// PoolStats reports occupancy without exposing domains or assigned addresses.
// A zero capacity means the pool has not started.
type PoolStats struct {
	Entries  int
	Capacity int
	IPv6     bool
}

// Stats takes a snapshot without looking up entries or changing LRU order.
func (h *Holder) Stats() PoolStats {
	h.mu.Lock()
	defer h.mu.Unlock()
	return PoolStats{
		Entries:  h.entries,
		Capacity: h.capacity,
		IPv6:     h.ipRange != nil && h.ipRange.IP.To4() == nil,
	}
}

// PoolStats reads a single pool by configuration index in constant time.
func (h *HolderMulti) PoolStats(index int) (PoolStats, bool) {
	if index < 0 || index >= len(h.holders) {
		return PoolStats{}, false
	}
	return h.holders[index].Stats(), true
}
