package burst

import (
	"math"
	"sync"
	"time"
)

// HealthPingStats is the statistics of HealthPingRTTS
type HealthPingStats struct {
	All       int
	Fail      int
	Deviation time.Duration
	Average   time.Duration
	Max       time.Duration
	Min       time.Duration
}

// HealthPingRTTS holds ping rtts for health Checker
type HealthPingRTTS struct {
	mu       sync.Mutex
	next     int
	cap      int
	validity time.Duration
	rtts     []pingRTT

	oldest time.Time
	stats  *HealthPingStats
}

type pingRTT struct {
	time  time.Time
	value time.Duration
}

// NewHealthPingResult returns a *HealthPingResult with specified capacity
func NewHealthPingResult(cap int, validity time.Duration) *HealthPingRTTS {
	return &HealthPingRTTS{cap: cap, validity: validity}
}

// Get gets statistics of the HealthPingRTTS
func (h *HealthPingRTTS) Get() *HealthPingStats {
	return h.GetWithCache()
}

// GetWithCache returns a copy, valid until the next write or sample expiration.
func (h *HealthPingRTTS) GetWithCache() *HealthPingStats {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	if h.stats == nil || (!h.oldest.IsZero() && now.Sub(h.oldest) > h.validity) {
		h.stats = h.getStatistics(now)
	}
	stats := *h.stats
	return &stats
}

// Put puts a new rtt to the HealthPingResult
func (h *HealthPingRTTS) Put(d time.Duration) {
	h.put(d)
}

// put reports whether an existing sample was overwritten.
func (h *HealthPingRTTS) put(d time.Duration) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.cap <= 0 {
		return false
	}
	h.stats = nil
	sample := pingRTT{time: time.Now(), value: d}
	if len(h.rtts) < h.cap {
		h.rtts = append(h.rtts, sample)
		return false
	}
	h.rtts[h.next] = sample
	h.next = (h.next + 1) % h.cap
	return true
}

func (h *HealthPingRTTS) getStatistics(now time.Time) *HealthPingStats {
	stats := &HealthPingStats{}
	stats.Fail = 0
	stats.Max = 0
	stats.Min = rttFailed
	sum := time.Duration(0)
	cnt := 0
	validRTTs := make([]time.Duration, 0)
	h.oldest = time.Time{}
	for _, rtt := range h.rtts {
		if rtt.value == rttUntested || now.Sub(rtt.time) > h.validity {
			continue
		}
		if h.oldest.IsZero() || rtt.time.Before(h.oldest) {
			h.oldest = rtt.time
		}
		if rtt.value == rttFailed {
			stats.Fail++
			continue
		}
		cnt++
		sum += rtt.value
		validRTTs = append(validRTTs, rtt.value)
		if stats.Max < rtt.value {
			stats.Max = rtt.value
		}
		if stats.Min > rtt.value {
			stats.Min = rtt.value
		}
	}
	stats.All = cnt + stats.Fail
	if cnt == 0 {
		stats.Min = 0
		return stats
	}
	stats.Average = sum / time.Duration(cnt)
	var std float64
	if cnt < 2 {
		// no enough data for standard deviation, we assume it's half of the average rtt
		// if we don't do this, standard deviation of 1 round tested nodes is 0, will always
		// selected before 2 or more rounds tested nodes
		std = float64(stats.Average / 2)
	} else {
		variance := float64(0)
		for _, rtt := range validRTTs {
			variance += math.Pow(float64(rtt-stats.Average), 2)
		}
		std = math.Sqrt(variance / float64(cnt))
	}
	stats.Deviation = time.Duration(std)
	return stats
}
