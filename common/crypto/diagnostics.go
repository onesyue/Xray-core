package crypto

import (
	"io"
	"sync"
	"sync/atomic"
)

// StreamSnapshot counts failures by stage, including discarded packet seals.
// Clean EOF and normal chunk limits are not failures. A short frame is counted
// as Truncated instead of ReadErrors.
type StreamSnapshot struct {
	ReadErrors, WriteErrors uint64
	Truncated, FrameErrors  uint64
	OpenErrors, SealErrors  uint64
}

// StreamDiagnostics can be shared by multiple readers and writers. Pass a
// pointer to SetDiagnostics to opt in. The zero value is ready for use.
type StreamDiagnostics struct {
	mu     sync.Mutex
	counts StreamSnapshot
}

// Snapshot copies the counters without retaining errors or stream contents.
func (d *StreamDiagnostics) Snapshot() StreamSnapshot {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.counts
}

type streamDiagnostics struct {
	target atomic.Pointer[StreamDiagnostics]
}

// SetDiagnostics attaches a collector to this stream. Passing nil disables
// collection (the default). This does not change the stream's I/O concurrency rules.
func (s *streamDiagnostics) SetDiagnostics(d *StreamDiagnostics) {
	s.target.Store(d)
}

type streamFailure uint8

const (
	readFailure streamFailure = iota
	writeFailure
	truncatedFrame
	invalidFrame
	openFailure
	sealFailure
)

func (s *streamDiagnostics) report(kind streamFailure, err error) error {
	if err == nil {
		return nil
	}
	d := s.target.Load()
	if d == nil {
		return err
	}
	d.mu.Lock()
	switch kind {
	case readFailure:
		d.counts.ReadErrors++
	case writeFailure:
		d.counts.WriteErrors++
	case truncatedFrame:
		d.counts.Truncated++
	case invalidFrame:
		d.counts.FrameErrors++
	case openFailure:
		d.counts.OpenErrors++
	case sealFailure:
		d.counts.SealErrors++
	}
	d.mu.Unlock()
	return err
}

func (s *streamDiagnostics) readError(err error, inFrame bool) error {
	if err == io.EOF && !inFrame {
		return err
	}
	if err == io.ErrUnexpectedEOF || err == io.EOF {
		return s.report(truncatedFrame, err)
	}
	return s.report(readFailure, err)
}
