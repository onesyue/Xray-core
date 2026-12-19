package bytespool

import (
	"math"
	"testing"
)

func TestNegativeSize(t *testing.T) {
	for _, size := range []int32{-1, math.MinInt32} {
		if GetPool(size) != nil {
			t.Errorf("GetPool(%d) returned a pool", size)
		}
		if b := Alloc(size); b != nil {
			t.Errorf("Alloc(%d) returned %d bytes", size, len(b))
			Free(b)
		}
	}
}

func TestOversizedAllocation(t *testing.T) {
	const size = 128*1024 + 1
	if GetPool(size) != nil {
		t.Fatal("oversized request matched a pool")
	}
	b := Alloc(size)
	if len(b) != size || cap(b) != size {
		t.Fatalf("oversized allocation len/cap = %d/%d, want %d/%d", len(b), cap(b), size, size)
	}
	Free(b[:1])
}

func TestPoolForCapacity(t *testing.T) {
	for _, capacity := range []int{0, 2047, 2049, 128*1024 + 1, math.MaxInt} {
		if poolForCapacity(capacity) != nil {
			t.Errorf("non-bucket capacity %d would be retained", capacity)
		}
	}
	for _, capacity := range []int32{2048, 8192, 32768, 131072} {
		if got := poolForCapacity(int(capacity)); got == nil || got != GetPool(capacity) {
			t.Errorf("capacity %d does not return to its original bucket", capacity)
		}
	}
}
