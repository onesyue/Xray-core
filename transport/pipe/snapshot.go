package pipe

// Snapshot describes the pipe at one instant. A negative limit means unlimited.
// Full uses the write threshold: a write may take the buffer past the limit.
type Snapshot struct {
	BufferedBytes   int32
	LimitBytes      int32
	Full            bool
	DiscardOverflow bool
	Closed          bool // No more writes, including after an interrupt.
	Interrupted     bool // Reads fail with io.ErrClosedPipe instead of EOF.
}

func (p *pipe) snapshot() Snapshot {
	p.Lock()
	defer p.Unlock()

	n := p.data.Len()
	return Snapshot{
		BufferedBytes:   n,
		LimitBytes:      p.option.limit,
		Full:            p.option.isFull(n),
		DiscardOverflow: p.option.discardOverflow,
		Closed:          p.state != open,
		Interrupted:     p.state == errord,
	}
}

// Snapshot reports the current pipe state without consuming data or pending errors.
func (r *Reader) Snapshot() Snapshot {
	return r.pipe.snapshot()
}

// Snapshot reports the same pipe state as Reader.Snapshot.
func (w *Writer) Snapshot() Snapshot {
	return w.pipe.snapshot()
}
