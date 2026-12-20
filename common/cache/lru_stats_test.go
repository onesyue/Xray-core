package cache

import (
	"sync"
	"testing"
)

type lruStats struct {
	Len, Capacity           int
	Hits, Misses, Evictions uint64
}

// measuredLru owns its cache so each operation and its counters are observed
// together. Both Get methods count lookups. Peeks and snapshots are read-only.
type measuredLru struct {
	mu                      sync.Mutex
	cache                   *lru
	hits, misses, evictions uint64
}

func newMeasuredLru(capacity int) *measuredLru {
	return &measuredLru{cache: NewLru(capacity).(*lru)}
}

func (m *measuredLru) Snapshot() lruStats {
	m.mu.Lock()
	defer m.mu.Unlock()
	return lruStats{
		Len: m.cache.doubleLinkedlist.Len(), Capacity: m.cache.capacity,
		Hits: m.hits, Misses: m.misses, Evictions: m.evictions,
	}
}

func (m *measuredLru) recordLookup(result any, ok bool) (any, bool) {
	if ok {
		m.hits++
	} else {
		m.misses++
	}
	return result, ok
}

func (m *measuredLru) Get(key any) (any, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.recordLookup(m.cache.Get(key))
}

func (m *measuredLru) GetKeyFromValue(value any) (any, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.recordLookup(m.cache.GetKeyFromValue(value))
}

func (m *measuredLru) PeekKeyFromValue(value any) (any, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.cache.PeekKeyFromValue(value)
}

func (m *measuredLru) Put(key, value any) {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, present := m.cache.keyToElement.Load(key)
	before := m.cache.doubleLinkedlist.Len()
	m.cache.Put(key, value)
	// A new key with no net growth displaced one entry, even at capacity zero.
	if !present && m.cache.doubleLinkedlist.Len() == before {
		m.evictions++
	}
}

func TestLruStatsSnapshot(t *testing.T) {
	c := newMeasuredLru(2)
	want := lruStats{Capacity: 2}
	if got := c.Snapshot(); got != want {
		t.Fatalf("empty snapshot = %+v, want %+v", got, want)
	}
	c.Get(1)
	c.Put(1, 10)
	c.Put(2, 20)
	c.Put(1, 11)
	c.GetKeyFromValue(20)
	c.Get(1)
	c.PeekKeyFromValue(20)

	want = lruStats{Len: 2, Capacity: 2, Hits: 2, Misses: 1}
	first, second := c.Snapshot(), c.Snapshot()
	if first != want || second != want {
		t.Fatalf("snapshots = %+v and %+v, want %+v", first, second, want)
	}
	c.Put(3, 30)
	if v, ok := c.Get(2); ok || v != nil {
		t.Fatalf("Get(2) = %v, %v after eviction", v, ok)
	}
	if v, ok := c.Get(1); !ok || v != 11 {
		t.Fatalf("Get(1) = %v, %v, want 11, true", v, ok)
	}
	want = lruStats{Len: 2, Capacity: 2, Hits: 3, Misses: 2, Evictions: 1}
	if got := c.Snapshot(); got != want {
		t.Fatalf("snapshot after eviction = %+v, want %+v", got, want)
	}
}

func TestLruStatsZeroCapacity(t *testing.T) {
	c := newMeasuredLru(0)
	c.Put(1, 10)
	c.Get(1)
	want := lruStats{Misses: 1, Evictions: 1}
	if got := c.Snapshot(); got != want {
		t.Fatalf("zero-capacity snapshot = %+v, want %+v", got, want)
	}
}
