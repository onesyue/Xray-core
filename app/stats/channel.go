package stats

import (
	"context"
	"slices"
	"sync"

	"github.com/xtls/xray-core/common/errors"
)

// Channel is an implementation of stats.Channel.
type Channel struct {
	access  sync.RWMutex
	run     *channelRun
	closing chan struct{} // non-nil during shutdown
	running bool
	retired bool // permanently removed from a manager

	blocking    bool
	bufferSize  int
	subsLimit   int
	diagnostics *channelDiagnostics
}

// Each start/close cycle owns its queue and senders. A restart must never
// deliver a pending message to a new subscriber or close a new subscription.
type channelRun struct {
	queue       chan channelMessage
	stop        chan struct{}
	pending     sync.WaitGroup
	subscribers []chan interface{} // protected by Channel.access
}

func newChannelRun(size int) *channelRun {
	return &channelRun{queue: make(chan channelMessage, size), stop: make(chan struct{})}
}

// NewChannel creates an instance of Statistics Channel.
func NewChannel(config *ChannelConfig) *Channel {
	size := max(0, int(config.GetBufferSize()))
	return &Channel{
		run:        newChannelRun(size),
		subsLimit:  int(config.GetSubscriberLimit()),
		bufferSize: size,
		blocking:   config.GetBlocking(),
	}
}

// Subscribers returns a detached list. Subscribers must not close the channels.
func (c *Channel) Subscribers() []chan interface{} {
	if c == nil {
		return nil
	}
	c.access.RLock()
	defer c.access.RUnlock()
	if c.run == nil {
		return nil
	}
	return slices.Clone(c.run.subscribers)
}

// Subscribe implements stats.Channel.
func (c *Channel) Subscribe() (chan interface{}, error) {
	if c == nil {
		return nil, errors.New("nil channel")
	}
	c.access.Lock()
	defer c.access.Unlock()
	r := c.run
	if r == nil {
		return nil, errors.New("channel closed")
	}
	if c.subsLimit > 0 && len(r.subscribers) >= c.subsLimit {
		return nil, errors.New("Number of subscribers has reached limit")
	}
	subscriber := make(chan interface{}, c.bufferSize)
	r.subscribers = append(r.subscribers, subscriber)
	return subscriber, nil
}

// Unsubscribe leaves in-flight deliveries and the subscriber's channel intact.
func (c *Channel) Unsubscribe(subscriber chan interface{}) error {
	if c == nil || subscriber == nil {
		return nil
	}
	c.access.Lock()
	defer c.access.Unlock()
	if r := c.run; r != nil {
		if i := slices.Index(r.subscribers, subscriber); i >= 0 {
			// Dispatch may still be iterating the previous slice.
			r.subscribers = slices.Concat(r.subscribers[:i], r.subscribers[i+1:])
		}
	}
	return nil
}

// Publish implements stats.Channel.
func (c *Channel) Publish(ctx context.Context, msg interface{}) {
	if c == nil {
		return
	}
	pub := channelMessage{message: msg}
	if c.diagnostics != nil {
		if drops := c.diagnostics.dropped.Load(); drops != nil {
			// Count a publication at most once, even if several deliveries fail.
			pub.onDrop = sync.OnceFunc(func() { drops.Add(1) })
		}
	}
	if ctx == nil {
		pub.drop()
		return
	}
	pub.done = ctx.Done()
	c.access.RLock()
	r := c.run
	if r != nil {
		// Register before Close can detach this run and wait for its senders.
		r.pending.Add(1)
	}
	c.access.RUnlock()
	if r == nil {
		pub.drop()
		return
	}
	defer r.pending.Done()
	send(r, c.blocking, pub, r.queue, pub)
}

// Running returns whether the channel is running.
func (c *Channel) Running() bool {
	if c == nil {
		return false
	}
	c.access.RLock()
	defer c.access.RUnlock()
	return c.running
}

// Start implements common.Runnable.
func (c *Channel) Start() error {
	if c == nil {
		return errors.New("nil channel")
	}
	c.access.Lock()
	defer c.access.Unlock()
	if c.retired {
		return errors.New("channel no longer registered")
	}
	if c.running {
		return nil
	}
	if c.run == nil {
		c.run = newChannelRun(c.bufferSize)
	}
	r := c.run
	c.running = true
	r.pending.Go(func() {
		for {
			select {
			case <-r.stop:
				return
			case pub := <-r.queue:
				c.access.RLock()
				subs := r.subscribers
				c.access.RUnlock()
				if len(subs) == 0 {
					pub.drop()
				}
				for _, sub := range subs {
					send(r, c.blocking, pub, sub, pub.message)
				}
			}
		}
	})
	return nil
}

// Close interrupts pending sends, then closes only this run's subscribers.
func (c *Channel) Close() error {
	return c.close(false)
}

func (c *Channel) close(retire bool) error {
	if c == nil {
		return nil
	}
	c.access.Lock()
	// A caller may still hold the result of a lookup after unregistration.
	// Prevent a late Start even when Close already detached the last run.
	if retire {
		c.retired = true
	}
	r := c.run
	if r == nil {
		closing := c.closing
		c.access.Unlock()
		if closing != nil {
			<-closing
		}
		return nil
	}
	// Concurrent closes wait for this run only. A restart can install a new
	// run while the old dispatcher is draining.
	closing := make(chan struct{})
	c.closing = closing
	c.run = nil
	c.running = false
	close(r.stop)
	c.access.Unlock()

	r.pending.Wait()
	close(r.queue)
	for pub := range r.queue {
		pub.drop()
	}
	for _, sub := range r.subscribers {
		close(sub)
	}
	c.access.Lock()
	close(closing)
	if c.closing == closing {
		c.closing = nil
	}
	c.access.Unlock()
	return nil
}

type channelMessage struct {
	done    <-chan struct{}
	message interface{}
	onDrop  func()
}

func (p channelMessage) drop() {
	if p.onDrop != nil {
		p.onDrop()
	}
}

// A full buffer defers non-blocking delivery. Only cancellation or shutdown
// abandons the send, and Close waits for every deferred sender.
func send[T any](r *channelRun, blocking bool, pub channelMessage, dst chan T, value T) {
	if !blocking {
		// Deliver immediately when possible. Cancellation only bounds the wait.
		select {
		case dst <- value:
			return
		default:
			r.pending.Go(func() { send(r, true, pub, dst, value) })
			return
		}
	}
	select {
	case dst <- value:
	case <-pub.done:
		pub.drop()
	case <-r.stop:
		pub.drop()
	}
}
