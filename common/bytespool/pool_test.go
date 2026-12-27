package bytespool

import (
	"math"
	"runtime/debug"
	"sync"
	"testing"
)

func TestAllocFreeZeroAllocs(t *testing.T) {
	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)

	for _, size := range []int32{512, 2048, 4096, 8192, 16384, 32768, 65536, 131072} {
		// Prime the current P's sync.Pool slot before measuring steady-state reuse.
		warm := Alloc(size)
		Free(warm)

		allocs := testing.AllocsPerRun(1000, func() {
			b := Alloc(size)
			b[0] = 1
			Free(b[:1])
		})
		if allocs != 0 {
			t.Fatalf("Alloc(%d)+Free allocated %v times/op, want 0", size, allocs)
		}
	}
}

func TestAllocAfterDirectPut(t *testing.T) {
	const size = int32(poolSize0)
	p := GetPool(size)
	for _, entry := range []any{make([]byte, 0, size), []byte(nil), []byte{1}, make([]byte, size+1), "not a buffer"} {
		p.Put(entry)
		b := Alloc(size)
		if len(b) != int(size) || cap(b) != int(size) {
			t.Fatalf("after Put(%T): len=%d cap=%d, want %d", entry, len(b), cap(b), size)
		}
	}
}

func TestAllocationBoundaries(t *testing.T) {
	if GetPool(math.MaxInt32) != nil {
		t.Fatal("maximum int32 request matched a pool")
	}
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
			if (GetPool(tc.size) != nil) != pooled {
				t.Errorf("unexpected GetPool(%d) != nil (want %t)", tc.size, pooled)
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
		{2047, 2048},
		{2048, 2048},
		{2049, 8192},
		{8191, 8192},
		{8192, 8192},
		{8193, 32768},
		{32767, 32768},
		{32768, 32768},
		{32769, 131072},
		{131071, 131072},
		{131072, 131072},
		{131073, 131073},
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
