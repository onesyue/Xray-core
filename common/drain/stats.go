package drain

import (
	"io"
	"sync"
)

// Stats counts completed operations, including bytes read before a short drain.
type Stats struct {
	AcknowledgedBytes uint64
	DrainCalls        uint64
	DrainedBytes      uint64
}

// StatsDrainer adds opt-in accounting to a Drainer. Snapshot can run concurrently
// with either operation. Calls to the wrapped Drainer retain its concurrency rules.
type StatsDrainer struct {
	drainer Drainer
	mu      sync.Mutex
	stats   Stats
}

// WithStats tracks only operations made through the returned drainer.
func WithStats(d Drainer) *StatsDrainer {
	return &StatsDrainer{drainer: d}
}

func (d *StatsDrainer) AcknowledgeReceive(size int) {
	d.drainer.AcknowledgeReceive(size)
	if size > 0 {
		d.mu.Lock()
		d.stats.AcknowledgedBytes += uint64(size)
		d.mu.Unlock()
	}
}

func (d *StatsDrainer) Drain(reader io.Reader) error {
	r := &countingReader{Reader: reader}
	err := d.drainer.Drain(r)
	d.mu.Lock()
	d.stats.DrainCalls++
	d.stats.DrainedBytes += r.bytes
	d.mu.Unlock()
	return err
}

// Snapshot returns a copy of the counters without waiting for in-flight I/O.
func (d *StatsDrainer) Snapshot() Stats {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.stats
}

type countingReader struct {
	io.Reader
	bytes uint64
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	r.bytes += uint64(n)
	return n, err
}
