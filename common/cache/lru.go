package cache

import (
	"container/list"
	"sync"
)

// Lru simple, fast lru cache implementation
type Lru interface {
	Get(key interface{}) (value interface{}, ok bool)
	GetKeyFromValue(value interface{}) (key interface{}, ok bool)
	PeekKeyFromValue(value interface{}) (key interface{}, ok bool) // Peek means check but NOT bring to top
	Put(key, value interface{})
}

// DiagnosticLru exposes per-cache counters without extending the Lru interface.
type DiagnosticLru interface {
	Lru
	Snapshot() LruSnapshot
}

// LruSnapshot counts all three kinds of lookup. Inserts exclude replacements.
type LruSnapshot struct {
	Hits, Misses, Inserts, Evictions uint64
}

// HitRatio is the fraction of successful lookups, or zero before any lookup.
func (s LruSnapshot) HitRatio() float64 {
	if s.Hits == 0 {
		return 0
	}
	return float64(s.Hits) / (float64(s.Hits) + float64(s.Misses))
}

// EvictionRatio is the fraction of inserts that evicted an entry.
func (s LruSnapshot) EvictionRatio() float64 {
	if s.Inserts == 0 {
		return 0
	}
	return float64(s.Evictions) / float64(s.Inserts)
}

type lru struct {
	mu             sync.Mutex
	capacity       int
	recency        list.List
	byKey, byValue map[any]*lruElement
	stats          *LruSnapshot
}

type lruElement struct {
	key, value any
	position   *list.Element
	// Equal values form a chain in assignment order, independent of recency.
	newer, older *lruElement
}

// NewLru initializes an LRU cache with diagnostics disabled.
func NewLru(capacity int) Lru {
	return newLru(capacity, nil)
}

// NewLruWithDiagnostics starts collecting counters on a new cache.
func NewLruWithDiagnostics(capacity int) DiagnosticLru {
	return newLru(capacity, new(LruSnapshot))
}

func newLru(capacity int, stats *LruSnapshot) *lru {
	return &lru{
		capacity: capacity,
		byKey:    make(map[any]*lruElement),
		byValue:  make(map[any]*lruElement),
		stats:    stats,
	}
}

func (l *lru) Snapshot() LruSnapshot {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stats == nil {
		return LruSnapshot{}
	}
	return *l.stats
}

func (l *lru) Get(key any) (any, bool) {
	return l.lookup(key, false, true)
}

func (l *lru) GetKeyFromValue(value any) (any, bool) {
	return l.lookup(value, true, true)
}

func (l *lru) PeekKeyFromValue(value any) (any, bool) {
	return l.lookup(value, true, false)
}

func (l *lru) lookup(query any, reverse, promote bool) (any, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	index := l.byKey
	if reverse {
		index = l.byValue
	}
	e := index[query]
	if e == nil {
		if l.stats != nil {
			l.stats.Misses++
		}
		return nil, false
	}
	if l.stats != nil {
		l.stats.Hits++
	}
	if promote {
		l.recency.MoveToFront(e.position)
	}
	if reverse {
		return e.key, true
	}
	return e.value, true
}

func (l *lru) unlinkValue(e *lruElement) {
	if e.newer != nil {
		e.newer.older = e.older
	} else if e.older != nil {
		l.byValue[e.value] = e.older
	} else {
		delete(l.byValue, e.value)
	}
	if e.older != nil {
		e.older.newer = e.newer
	}
}

func (l *lru) Put(key, value any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	e := l.byKey[key]
	if e != nil {
		l.unlinkValue(e)
		l.recency.MoveToFront(e.position)
	} else {
		e = &lruElement{key: key}
		e.position = l.recency.PushFront(e)
		// NaN (also inside arrays or structs) cannot be looked up or
		// deleted from a map. Only index the searchable side of the pair.
		if key == key {
			l.byKey[key] = e
		}
		if l.stats != nil {
			l.stats.Inserts++
		}
	}
	e.value, e.newer, e.older = value, nil, nil
	if value == value {
		e.older = l.byValue[value]
		if e.older != nil {
			e.older.newer = e
		}
		l.byValue[value] = e
	}

	if l.recency.Len() > l.capacity {
		old := l.recency.Remove(l.recency.Back()).(*lruElement)
		delete(l.byKey, old.key)
		l.unlinkValue(old)
		if l.stats != nil {
			l.stats.Evictions++
		}
	}
}
