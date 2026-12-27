package bytespool

import "sync"

// The following parameters control the size of buffer pools.
// There are numPools pools. Starting from 2k size, the size of each pool is sizeMulti of the previous one.
// Package buf is guaranteed to not use buffers larger than the largest pool.
// Other packets may use larger buffers.
const (
	numPools  = 4
	sizeMulti = 4

	poolSize0 = 2048
	poolSize1 = poolSize0 * sizeMulti // 8192
	poolSize2 = poolSize1 * sizeMulti // 32768
	poolSize3 = poolSize2 * sizeMulti // 131072
)

var (
	pool = [numPools]sync.Pool{
		{New: func() any { return new([poolSize0]byte) }},
		{New: func() any { return new([poolSize1]byte) }},
		{New: func() any { return new([poolSize2]byte) }},
		{New: func() any { return new([poolSize3]byte) }},
	}
	poolSize = [numPools]int32{poolSize0, poolSize1, poolSize2, poolSize3}
)

// GetPool returns a sync.Pool that generates bytes array with at least the given size.
// It may return nil if no such pool exists.
//
// xray:api:stable
func GetPool(size int32) *sync.Pool {
	if size < 0 {
		return nil
	}
	for idx, ps := range poolSize {
		if size <= ps {
			return &pool[idx]
		}
	}
	return nil
}

// Alloc returns a byte slice with at least the given size. Minimum size of returned slice is 2048.
// Negative sizes return nil. Sizes above the largest bucket are allocated directly.
//
// xray:api:stable
func Alloc(size int32) []byte {
	if size < 0 {
		return nil
	}
	switch {
	case size <= poolSize0:
		switch v := pool[0].Get().(type) {
		case *[poolSize0]byte:
			return v[:]
		case []byte:
			if cap(v) == poolSize0 {
				return v[:poolSize0]
			}
		}
		return make([]byte, poolSize0)
	case size <= poolSize1:
		switch v := pool[1].Get().(type) {
		case *[poolSize1]byte:
			return v[:]
		case []byte:
			if cap(v) == poolSize1 {
				return v[:poolSize1]
			}
		}
		return make([]byte, poolSize1)
	case size <= poolSize2:
		switch v := pool[2].Get().(type) {
		case *[poolSize2]byte:
			return v[:]
		case []byte:
			if cap(v) == poolSize2 {
				return v[:poolSize2]
			}
		}
		return make([]byte, poolSize2)
	case size <= poolSize3:
		switch v := pool[3].Get().(type) {
		case *[poolSize3]byte:
			return v[:]
		case []byte:
			if cap(v) == poolSize3 {
				return v[:poolSize3]
			}
		}
		return make([]byte, poolSize3)
	default:
		return make([]byte, size)
	}
}

// Free returns a slice to its pool only if its capacity matches a bucket.
//
// xray:api:stable
func Free(b []byte) {
	switch cap(b) {
	case poolSize0:
		b = b[:poolSize0]
		pool[0].Put((*[poolSize0]byte)(b))
	case poolSize1:
		b = b[:poolSize1]
		pool[1].Put((*[poolSize1]byte)(b))
	case poolSize2:
		b = b[:poolSize2]
		pool[2].Put((*[poolSize2]byte)(b))
	case poolSize3:
		b = b[:poolSize3]
		pool[3].Put((*[poolSize3]byte)(b))
	}
}
