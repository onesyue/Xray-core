package cache_test

import (
	"testing"

	. "github.com/xtls/xray-core/common/cache"
)

func TestLruReplaceValue(t *testing.T) {
	lru := NewLru(2)
	lru.Put(2, 6)
	lru.Put(1, 5)
	lru.Put(1, 2)
	v, _ := lru.Get(1)
	if v != 2 {
		t.Error("should get 2", v)
	}
	v, _ = lru.Get(2)
	if v != 6 {
		t.Error("should get 6", v)
	}
}

func TestLruRemoveOld(t *testing.T) {
	lru := NewLru(2)
	v, ok := lru.Get(2)
	if ok {
		t.Error("should get nil", v)
	}
	lru.Put(1, 1)
	lru.Put(2, 2)
	v, _ = lru.Get(1)
	if v != 1 {
		t.Error("should get 1", v)
	}
	lru.Put(3, 3)
	v, ok = lru.Get(2)
	if ok {
		t.Error("should get nil", v)
	}
	lru.Put(4, 4)
	v, ok = lru.Get(1)
	if ok {
		t.Error("should get nil", v)
	}
	v, _ = lru.Get(3)
	if v != 3 {
		t.Error("should get 3", v)
	}
	v, _ = lru.Get(4)
	if v != 4 {
		t.Error("should get 4", v)
	}
}

func TestGetKeyFromValue(t *testing.T) {
	lru := NewLru(2)
	lru.Put(3, 3)
	lru.Put(2, 2)
	lru.GetKeyFromValue(3)
	lru.Put(1, 1)
	v, ok := lru.GetKeyFromValue(2)
	if ok {
		t.Error("should get nil", v)
	}
	v, _ = lru.GetKeyFromValue(3)
	if v != 3 {
		t.Error("should get 3", v)
	}
}

func TestPeekKeyFromValue(t *testing.T) {
	lru := NewLru(2)
	lru.Put(3, 3)
	lru.Put(2, 2)
	lru.PeekKeyFromValue(3)
	lru.Put(1, 1)
	v, ok := lru.PeekKeyFromValue(3)
	if ok {
		t.Error("should get nil", v)
	}
	v, _ = lru.PeekKeyFromValue(2)
	if v != 2 {
		t.Error("should get 2", v)
	}
}

func TestLruReverseReplacement(t *testing.T) {
	c := NewLru(1)
	c.Put(1, 10)
	c.Put(1, 11)
	if _, ok := c.PeekKeyFromValue(10); ok {
		t.Error("stale reverse entry after replacement")
	}
	if k, ok := c.GetKeyFromValue(11); !ok || k != 1 {
		t.Error("missing reverse entry after replacement")
	}
	c.Put(2, 11)
	if k, ok := c.PeekKeyFromValue(11); !ok || k != 2 {
		t.Error("eviction removed the newer reverse entry")
	}
	if _, ok := c.GetKeyFromValue(10); ok {
		t.Error("stale reverse entry after eviction")
	}
}

func TestLruReverseDuplicate(t *testing.T) {
	c := NewLru(2)
	c.Put(1, 10)
	c.Put(2, 10)
	if k, ok := c.PeekKeyFromValue(10); !ok || k != 2 {
		t.Fatal("expected the most recent assignment")
	}
	c.Get(1)
	c.Put(3, 30)
	if k, ok := c.GetKeyFromValue(10); !ok || k != 1 {
		t.Error("evicting the newest assignment hid a live key")
	}
	c.Put(3, 10)
	c.Put(3, 30)
	if k, ok := c.PeekKeyFromValue(10); !ok || k != 1 {
		t.Error("replacing the newest assignment hid a live key")
	}
}

func TestLruParallelPeek(t *testing.T) {
	c := NewLruWithDiagnostics(1)
	c.Put(1, 2)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 1000 {
			c.Put(1, 2)
		}
	}()
	for range 1000 {
		if k, ok := c.PeekKeyFromValue(2); !ok || k != 1 {
			t.Error("inconsistent reverse lookup")
			break
		}
		if s := c.Snapshot(); s.Hits == 0 || s.Inserts != 1 {
			t.Fatal("inconsistent concurrent snapshot")
		}
	}
	<-done
}

func TestLruSnapshot(t *testing.T) {
	off := NewLru(0)
	off.Put(1, 1)
	off.Get(1)
	if off.(DiagnosticLru).Snapshot() != (LruSnapshot{}) {
		t.Fatal("diagnostics enabled by default")
	}

	c := NewLruWithDiagnostics(2)
	if s := c.Snapshot(); s.HitRatio() != 0 || s.EvictionRatio() != 0 {
		t.Fatal("empty ratios must be zero")
	}
	c.Put(1, 1)
	c.Put(2, 2)
	c.Put(2, 3)
	c.PeekKeyFromValue(1)
	c.Put(3, 4)
	c.Get(1)
	c.GetKeyFromValue(3)
	c.PeekKeyFromValue(2)
	want := LruSnapshot{Hits: 2, Misses: 2, Inserts: 3, Evictions: 1}
	s := c.Snapshot()
	if s != want || s.HitRatio() != 0.5 || s.EvictionRatio() != 1.0/3 {
		t.Fatalf("unexpected counters: %+v", s)
	}
	s.Hits++
	if c.Snapshot() != want {
		t.Fatal("snapshot changed live counters")
	}
	zero := NewLruWithDiagnostics(0)
	zero.Put(1, 1)
	if _, ok := zero.PeekKeyFromValue(1); ok || zero.Snapshot().EvictionRatio() != 1 {
		t.Fatal("zero capacity retained an entry or missed eviction")
	}
}
