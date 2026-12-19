package peer

// LatencySnapshot summarizes a set of samples. Mean is rounded down.
type LatencySnapshot struct {
	Count int
	Min   uint64
	Max   uint64
	Mean  uint64
}

// SnapshotLatency reads samples without modifying them. An empty set returns
// the zero value, distinct from a single zero latency sample.
func SnapshotLatency(samples []uint64) LatencySnapshot {
	if len(samples) == 0 {
		return LatencySnapshot{}
	}
	s := LatencySnapshot{Count: len(samples), Min: samples[0], Max: samples[0]}
	n := uint64(len(samples))
	var remainder uint64
	for _, v := range samples {
		s.Min = min(s.Min, v)
		s.Max = max(s.Max, v)
		// Divide before adding so the sum of large samples cannot overflow.
		s.Mean += v / n
		remainder += v % n
		if remainder >= n {
			s.Mean++
			remainder -= n
		}
	}
	return s
}
