package stats

import (
	"math"
	"sync/atomic"
)

// Counter is an implementation of stats.Counter.
type Counter struct {
	value atomic.Int64
}

// Value implements stats.Counter.
func (c *Counter) Value() int64 {
	return c.value.Load()
}

// Set implements stats.Counter.
func (c *Counter) Set(newValue int64) int64 {
	return c.value.Swap(newValue)
}

// Add returns the updated value, saturating at the signed limits on overflow.
func (c *Counter) Add(delta int64) int64 {
	for {
		old := c.value.Load()
		next := old + delta
		if delta > 0 && next < old {
			next = math.MaxInt64
		} else if delta < 0 && next > old {
			next = math.MinInt64
		}
		if c.value.CompareAndSwap(old, next) {
			return next
		}
	}
}
