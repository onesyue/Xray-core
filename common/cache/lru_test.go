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
				// Other writers can evict this key before either lookup.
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
