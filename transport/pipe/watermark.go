package pipe

// BufferWatermark describes the buffer at the time of inspection.
type BufferWatermark struct {
	BufferedBytes int32
	LimitBytes    int32 // A negative limit means unlimited.
	// Full matches the write threshold. A write at the limit is still allowed.
	Full            bool
	DiscardOverflow bool
	Closed          bool // Further writes are rejected, including after interruption.
	Interrupted     bool
}

func (p *pipe) watermark() BufferWatermark {
	p.Lock()
	defer p.Unlock()

	n := p.data.Len()
	return BufferWatermark{
		BufferedBytes:   n,
		LimitBytes:      p.option.limit,
		Full:            p.option.isFull(n),
		DiscardOverflow: p.option.discardOverflow,
		Closed:          p.state != open,
		Interrupted:     p.state == errord,
	}
}

// BufferWatermark takes a read-only snapshot without consuming buffered data.
func (r *Reader) BufferWatermark() BufferWatermark {
	return r.pipe.watermark()
}

// BufferWatermark takes a read-only snapshot without waiting for buffer space.
func (w *Writer) BufferWatermark() BufferWatermark {
	return w.pipe.watermark()
}
