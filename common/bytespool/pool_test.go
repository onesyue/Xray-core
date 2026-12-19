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

func TestBucketSize(t *testing.T) {
	for _, tt := range []struct {
		name string
		size int32
		want int32
	}{
		{"negative", -1, 0},
		{"zero", 0, 2048},
		{"2 KiB", 2048, 2048},
		{"above 2 KiB", 2049, 8192},
		{"8 KiB", 8192, 8192},
		{"above 8 KiB", 8193, 32768},
		{"32 KiB", 32768, 32768},
		{"above 32 KiB", 32769, 131072},
		{"128 KiB", 131072, 131072},
		{"oversized", 131073, 0},
		{"max int32", math.MaxInt32, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, ok := BucketSize(tt.size)
			if got != tt.want || ok != (tt.want != 0) || ok != (GetPool(tt.size) != nil) {
				t.Fatalf("BucketSize(%d) = (%d, %t), want capacity %d and agreement with GetPool", tt.size, got, ok, tt.want)
			}
			if !ok {
				return
			}
			for range 16 {
				b := Alloc(tt.size)
				if len(b) != int(got) || cap(b) != int(got) {
					t.Fatalf("Alloc(%d) len/cap = %d/%d, want %d/%d", tt.size, len(b), cap(b), got, got)
				}
				b[0] = 1
				Free(b[:1])
			}
		})
	}
}
