package cache

import (
	"math"
	"testing"
)

func TestLruNonReflexiveIndex(t *testing.T) {
	c := NewLru(1).(*lru)
	for range 4 {
		c.Put(1, math.NaN())
	}
	if _, ok := c.Get(1); !ok || len(c.byValue) != 0 {
		t.Fatal("non-reflexive values left unreachable reverse entries")
	}
	for range 4 {
		c.Put(math.NaN(), 1)
	}
	if _, ok := c.GetKeyFromValue(1); !ok || len(c.byKey) != 0 {
		t.Fatal("non-reflexive keys left unreachable forward entries")
	}
	c.Put(2, 2)
	if len(c.byKey) != 1 || len(c.byValue) != 1 {
		t.Fatal("indexes exceeded capacity")
	}
}
