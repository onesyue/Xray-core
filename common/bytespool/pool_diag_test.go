package bytespool

import (
	"math"
	"sync"
	"testing"
)

func TestSnapshotCapacities(t *testing.T) {
	want := [4]int32{2048, 8192, 32768, 131072}
	sizes := Snapshot()
	if sizes != want {
		t.Fatalf("capacities = %v, want %v", sizes, want)
	}
	sizes[0] = 0
	if Snapshot() != want {
		t.Fatal("snapshot aliases pool configuration")
	}
	for _, size := range want {
		if p := poolForCapacity(int(size)); p == nil || p != GetPool(size) {
			t.Fatalf("capacity %d does not return to its own pool", size)
		}
	}
	for _, capacity := range []int{0, 2049, 131073, math.MaxInt} {
		if poolForCapacity(capacity) != nil {
			t.Fatalf("would retain non-bucket capacity %d", capacity)
		}
	}
	if _, ok := BucketSize(math.MaxInt32); ok || GetPool(math.MaxInt32) != nil {
		t.Fatal("maximum int32 request matched a pool")
	}
}

func TestAllocAfterDirectPut(t *testing.T) {
	size := Snapshot()[0]
	p := GetPool(size)
	for _, entry := range []any{make([]byte, 0, size), []byte(nil), []byte{1}, make([]byte, size+1), "not a buffer"} {
		p.Put(entry)
		// sync.Pool may drop entries at any time. Only the size is guaranteed.
		b := Alloc(size)
		if len(b) != int(size) || cap(b) != int(size) {
			t.Fatalf("after Put(%T): len=%d cap=%d, want %d", entry, len(b), cap(b), size)
		}
	}
}

func TestAllocationBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name     string
		size     int32
		capacity int
	}{
		{"minimum", math.MinInt32, 0},
		{"negative", -1, 0},
		{"zero", 0, 2048},
		{"first", 2048, 2048},
		{"second", 2049, 8192},
		{"third", 8193, 32768},
		{"fourth", 32769, 131072},
		{"largest", 131072, 131072},
		{"direct", 131073, 131073},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pooled := tc.size >= 0 && tc.size <= 131072
			size, ok := BucketSize(tc.size)
			if ok != pooled || (GetPool(tc.size) != nil) != pooled || (ok && int(size) != tc.capacity) || (!ok && size != 0) {
				t.Errorf("unexpected pool selection for %d bytes: capacity %d, pooled %t", tc.size, size, ok)
			}
			b := Alloc(tc.size)
			if (b == nil) != (tc.size < 0) || len(b) != tc.capacity || cap(b) != tc.capacity {
				t.Fatalf("Alloc(%d) len/cap = %d/%d, want %d", tc.size, len(b), cap(b), tc.capacity)
			}
			Free(b[:0])
		})
	}
}

func TestConcurrentAllocFree(t *testing.T) {
	requests := []struct {
		size int32
		want int
	}{
		{2047, 2048}, {2048, 2048}, {2049, 8192},
		{8191, 8192}, {8192, 8192}, {8193, 32768},
		{32767, 32768}, {32768, 32768}, {32769, 131072},
		{131071, 131072}, {131072, 131072}, {131073, 131073},
	}
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Go(func() {
			for range 16 {
				for _, r := range requests {
					b := Alloc(r.size)
					if len(b) != r.want || cap(b) != r.want {
						t.Errorf("Alloc(%d) len/cap = %d/%d, want %d", r.size, len(b), cap(b), r.want)
						return
					}
					b[0], b[len(b)-1] = byte(worker), byte(worker)
					Free(b[:0])
				}
			}
		})
	}
	wg.Wait()
}
