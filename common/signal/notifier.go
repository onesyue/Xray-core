package signal

import "sync/atomic"

// Notifier is a utility for notifying changes. The change producer may notify changes multiple time, and the consumer may get notified asynchronously.
type Notifier struct {
	c         chan struct{}
	coalesced atomic.Uint64
}

// NotifierStats describes the buffered notification and the total number of
// signals merged into an already pending notification.
type NotifierStats struct {
	Pending   bool
	Coalesced uint64
}

// Snapshot samples the queue and counter independently without receiving a signal.
func (n *Notifier) Snapshot() NotifierStats {
	return NotifierStats{Pending: len(n.c) != 0, Coalesced: n.coalesced.Load()}
}

// NewNotifier creates a new Notifier.
func NewNotifier() *Notifier {
	return &Notifier{
		c: make(chan struct{}, 1),
	}
}

// Signal signals a change, usually by producer. This method never blocks.
func (n *Notifier) Signal() {
	select {
	case n.c <- struct{}{}:
	default:
		n.coalesced.Add(1)
	}
}

// Wait returns a channel for waiting for changes. The returned channel never gets closed.
func (n *Notifier) Wait() <-chan struct{} {
	return n.c
}
