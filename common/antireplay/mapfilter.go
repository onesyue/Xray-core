package antireplay

import (
	"sync"
	"time"
)

// ReplayFilter checks for replay attacks.
type ReplayFilter[T comparable] struct {
	lock      sync.Mutex
	poolA     map[T]struct{}
	poolB     map[T]struct{}
	interval  time.Duration
	lastClean time.Time
	stats     *ReplaySnapshot
}

// ReplaySnapshot reports occupancy of both generations. The maps are uncapped,
// so PeakEntries is a high-water mark, not a configured capacity.
type ReplaySnapshot struct {
	Accepted, Rejected, Rotations                uint64
	CurrentEntries, PreviousEntries, PeakEntries int
}

// NewMapFilter creates a filter with a rotation interval in seconds.
func NewMapFilter[T comparable](interval int64) *ReplayFilter[T] {
	const maxDuration time.Duration = 1<<63 - 1
	duration := maxDuration
	if interval <= int64(maxDuration/time.Second) {
		duration = time.Duration(interval) * time.Second
	}
	filter := &ReplayFilter[T]{
		poolA:     make(map[T]struct{}),
		poolB:     make(map[T]struct{}),
		interval:  duration,
		lastClean: time.Now(),
	}
	return filter
}

// NewMapFilterWithDiagnostics enables counters for the lifetime of this filter.
func NewMapFilterWithDiagnostics[T comparable](interval int64) *ReplayFilter[T] {
	filter := NewMapFilter[T](interval)
	filter.stats = new(ReplaySnapshot)
	return filter
}

// Snapshot returns a copy without rotating the filter. Disabled filters return zero.
func (filter *ReplayFilter[T]) Snapshot() ReplaySnapshot {
	filter.lock.Lock()
	defer filter.lock.Unlock()
	if filter.stats == nil {
		return ReplaySnapshot{}
	}
	s := *filter.stats
	s.CurrentEntries, s.PreviousEntries = len(filter.poolA), len(filter.poolB)
	return s
}

// Check determines if there are duplicate records.
func (filter *ReplayFilter[T]) Check(sum T) bool {
	filter.lock.Lock()
	defer filter.lock.Unlock()

	now := time.Now()
	if now.Sub(filter.lastClean) >= filter.interval {
		filter.poolB = filter.poolA
		filter.poolA = make(map[T]struct{})
		filter.lastClean = now
		if filter.stats != nil {
			filter.stats.Rotations++
		}
	}

	_, existsA := filter.poolA[sum]
	_, existsB := filter.poolB[sum]
	if existsA || existsB {
		if filter.stats != nil {
			filter.stats.Rejected++
		}
		return false
	}
	filter.poolA[sum] = struct{}{}
	if s := filter.stats; s != nil {
		s.Accepted++
		s.PeakEntries = max(s.PeakEntries, len(filter.poolA)+len(filter.poolB))
	}
	return true
}
