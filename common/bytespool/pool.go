package bytespool

import "sync"

func createAllocFunc(size int32) func() interface{} {
	return func() interface{} {
		return make([]byte, size)
	}
}

// The following parameters controls the size of buffer pools.
// There are numPools pools. Starting from 2k size, the size of each pool is sizeMulti of the previous one.
// Package buf is guaranteed to not use buffers larger than the largest pool.
// Other packets may use larger buffers.
const (
	numPools  = 4
	sizeMulti = 4
)

var (
	pool     [numPools]sync.Pool
	poolSize [numPools]int32
)

func init() {
	size := int32(2048)
	for i := 0; i < numPools; i++ {
		pool[i] = sync.Pool{
			New: createAllocFunc(size),
		}
		poolSize[i] = size
		size *= sizeMulti
	}
}

func bucketIndex(size int32) int {
	if size < 0 {
		return -1
	}
	for idx, ps := range poolSize {
		if size <= ps {
			return idx
		}
	}
	return -1
}

// Snapshot returns the bucket capacities in bytes, smallest first.
// It copies the configuration without borrowing buffers from the pools.
func Snapshot() [numPools]int32 {
	return poolSize
}

// BucketSize reports the capacity of the smallest pool that fits size,
// without acquiring a buffer. Negative and oversized requests return (0, false).
func BucketSize(size int32) (int32, bool) {
	if idx := bucketIndex(size); idx >= 0 {
		return poolSize[idx], true
	}
	return 0, false
}

// GetPool returns the smallest pool that fits size, or nil for negative
// sizes and sizes larger than the largest pool.
//
// xray:api:stable
func GetPool(size int32) *sync.Pool {
	if idx := bucketIndex(size); idx >= 0 {
		return &pool[idx]
	}
	return nil
}

// Alloc returns a byte slice with at least the given size. Minimum size of returned slice is 2048.
// Negative sizes return nil. Sizes above the largest bucket are allocated directly.
//
// xray:api:stable
func Alloc(size int32) []byte {
	if idx := bucketIndex(size); idx >= 0 {
		// GetPool also allows direct Put calls, bypassing Free.
		b, _ := pool[idx].Get().([]byte)
		if cap(b) == int(poolSize[idx]) {
			return b[:cap(b)]
		}
		return make([]byte, poolSize[idx])
	}
	if size < 0 {
		return nil
	}
	return make([]byte, size)
}

func poolForCapacity(capacity int) *sync.Pool {
	for i := numPools - 1; i >= 0; i-- {
		if capacity == int(poolSize[i]) {
			return &pool[i]
		}
	}
	return nil
}

// Free returns a slice to its pool only if its capacity matches a bucket.
//
// xray:api:stable
func Free(b []byte) {
	if p := poolForCapacity(cap(b)); p != nil {
		p.Put(b[:cap(b)])
	}
}
