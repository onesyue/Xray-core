package cache_test

import (
	"sync"
	"testing"

	. "github.com/xtls/xray-core/common/cache"
)

func TestLruReplaceValue(t *testing.T) {
	lru := NewLru(2)
	lru.Put(2, 6)
	lru.Put(1, 5)
	lru.Put(1, 2)
	if k, ok := lru.PeekKeyFromValue(5); ok || k != nil {
		t.Errorf("replaced value still maps to %v", k)
	}
	if k, ok := lru.GetKeyFromValue(2); !ok || k != 1 {
		t.Errorf("replacement maps to %v, %v, want 1, true", k, ok)
	}
	v, _ := lru.Get(1)
	if v != 2 {
		t.Error("should get 2", v)
	}
	v, _ = lru.Get(2)
	if v != 6 {
		t.Error("should get 6", v)
	}
	lru.Put(3, 7)
	for _, value := range []int{2, 5} {
		if k, ok := lru.GetKeyFromValue(value); ok || k != nil {
			t.Errorf("evicted value %d still maps to %v", value, k)
		}
	}
}

func TestLruSharedValue(t *testing.T) {
	c := NewLru(2)
	c.Put(1, 7)
	c.Put(2, 7)
	check := func(want int) {
		t.Helper()
		if k, ok := c.PeekKeyFromValue(7); !ok || k != want {
			t.Fatalf("PeekKeyFromValue(7) = %v, %v, want %d, true", k, ok, want)
		}
	}
	check(2)
	c.Put(3, 7) // Evict the oldest key sharing this value.
	check(3)
	c.Put(3, 8)
	check(2)
	c.Put(3, 7)
	c.Get(2) // Evict the latest writer while the older key remains.
	c.Put(4, 9)
	check(2)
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

func TestLruConcurrentGetPutEvict(t *testing.T) {
	const capacity, keys = 8, 32
	c := NewLru(capacity)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := range 256 {
				key := (i + worker) % keys
				value := key + keys
				c.Put(key, value)
				// Other writers can evict this key before any lookup.
				if k, ok := c.PeekKeyFromValue(value); (ok && k != key) || (!ok && k != nil) {
					t.Errorf("PeekKeyFromValue(%d) = %v, %v, want %d or a miss", value, k, ok, key)
					return
				}
				if v, ok := c.Get(key); (ok && v != value) || (!ok && v != nil) {
					t.Errorf("Get(%d) = %v, %v, want %d or a miss", key, v, ok, value)
					return
				}
				if k, ok := c.GetKeyFromValue(value); (ok && k != key) || (!ok && k != nil) {
					t.Errorf("GetKeyFromValue(%d) = %v, %v, want %d or a miss", value, k, ok, key)
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()

	// With writers stopped, both directions must agree on the surviving entries.
	resident := 0
	for key := range keys {
		value := key + keys
		v, found := c.Get(key)
		k, reverse := c.PeekKeyFromValue(value)
		if found != reverse || (found && (v != value || k != key)) {
			t.Fatalf("Get(%d) = %v, %v, PeekKeyFromValue(%d) = %v, %v", key, v, found, value, k, reverse)
		}
		if found {
			resident++
		}
	}
	if resident != capacity {
		t.Errorf("resident keys = %d, want %d", resident, capacity)
	}
}
