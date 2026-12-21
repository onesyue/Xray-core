package done

import "sync"

// Instance is a utility for notifications of something being done.
// Use New to create one. Copies share the channel and its close guard.
type Instance struct {
	c    chan struct{}
	once *sync.Once
}

// New returns a new Done.
func New() *Instance {
	return &Instance{
		c:    make(chan struct{}),
		once: new(sync.Once),
	}
}

// Done returns true if Close() is called.
func (d *Instance) Done() bool {
	select {
	case <-d.Wait():
		return true
	default:
		return false
	}
}

// Wait returns a channel for waiting for done.
func (d *Instance) Wait() <-chan struct{} {
	return d.c
}

// Close wakes all waiters. Repeated calls and calls on a zero Instance have no effect.
func (d *Instance) Close() error {
	if d.once != nil {
		d.once.Do(func() { close(d.c) })
	}
	return nil
}
