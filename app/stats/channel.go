package stats

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/xtls/xray-core/common/errors"
)

// Channel is an implementation of stats.Channel.
type Channel struct {
	channel     chan channelMessage
	subscribers []chan interface{}

	access    sync.RWMutex // subscribers
	lifecycle sync.RWMutex
	running   bool
	closed    chan struct{}
	workers   sync.WaitGroup

	// Channel options
	blocking   bool // Set blocking state if channel buffer reaches limit
	bufferSize int  // Set to 0 as no buffering
	subsLimit  int  // Set to 0 as no subscriber limit
}

// NewChannel creates an instance of Statistics Channel.
func NewChannel(config *ChannelConfig) *Channel {
	return &Channel{
		channel:    make(chan channelMessage, config.BufferSize),
		closed:     make(chan struct{}),
		subsLimit:  int(config.SubscriberLimit),
		bufferSize: int(config.BufferSize),
		blocking:   config.Blocking,
	}
}

// Subscribers implements stats.Channel.
func (c *Channel) Subscribers() []chan interface{} {
	c.access.RLock()
	defer c.access.RUnlock()
	return slices.Clone(c.subscribers)
}

// Subscribe implements stats.Channel.
func (c *Channel) Subscribe() (chan interface{}, error) {
	c.access.Lock()
	defer c.access.Unlock()
	if c.subsLimit > 0 && len(c.subscribers) >= c.subsLimit {
		return nil, errors.New("Number of subscribers has reached limit")
	}
	subscriber := make(chan interface{}, c.bufferSize)
	c.subscribers = append(c.subscribers, subscriber)
	return subscriber, nil
}

// Unsubscribe implements stats.Channel.
func (c *Channel) Unsubscribe(subscriber chan interface{}) error {
	c.access.Lock()
	defer c.access.Unlock()
	for i, s := range c.subscribers {
		if s == subscriber {
			// Copy to new memory block to prevent modifying original data
			subscribers := make([]chan interface{}, len(c.subscribers)-1)
			copy(subscribers[:i], c.subscribers[:i])
			copy(subscribers[i:], c.subscribers[i+1:])
			c.subscribers = subscribers
		}
	}
	return nil
}

// Publish implements stats.Channel.
func (c *Channel) Publish(ctx context.Context, msg interface{}) {
	c.publish(channelMessage{context: ctx, message: msg})
}

// PublishWithTimeout lets a queued message outlive its caller. Queueing and
// delivery share a single deadline, including time spent waiting for Start.
func (c *Channel) PublishWithTimeout(timeout time.Duration, msg any) {
	c.publish(channelMessage{context: context.Background(), message: msg, deadline: time.Now().Add(timeout)})
}

func (c *Channel) publish(pub channelMessage) {
	c.lifecycle.RLock()
	queue, stop := c.channel, c.closed
	if queue == nil {
		c.lifecycle.RUnlock()
		return
	}
	if c.blocking {
		// Do not hold the lifecycle lock across a blocking send.
		c.lifecycle.RUnlock()
		pub.publish(queue, stop)
		return
	}
	defer c.lifecycle.RUnlock()
	select {
	case queue <- pub:
	default:
		c.workers.Go(func() { pub.publish(queue, stop) })
	}
}

// Running returns whether the channel is running.
func (c *Channel) Running() bool {
	c.lifecycle.RLock()
	defer c.lifecycle.RUnlock()
	return c.running
}

// Start implements common.Runnable.
func (c *Channel) Start() error {
	c.lifecycle.Lock()
	defer c.lifecycle.Unlock()
	if c.running {
		return nil
	}
	// Preserve messages queued before the first Start, but never reuse
	// a queue that publishers from a previous run can still reach.
	if c.channel == nil {
		c.channel = make(chan channelMessage, c.bufferSize)
		c.closed = make(chan struct{})
	}
	c.running = true
	c.workers.Go(c.run)
	return nil
}

func (c *Channel) run() {
	for {
		select {
		case <-c.closed:
			return
		case pub := <-c.channel:
			// Unsubscribe copies the slice, so an in-flight delivery keeps
			// its original audience without holding the lock during sends.
			c.access.RLock()
			subs := c.subscribers
			c.access.RUnlock()
			for _, sub := range subs {
				if !pub.deadline.IsZero() && !time.Now().Before(pub.deadline) {
					break
				}
				if c.blocking {
					pub.broadcast(sub, c.closed)
					continue
				}
				select {
				case sub <- pub.message:
				case <-c.closed:
					return
				default:
					c.workers.Go(func() { pub.broadcast(sub, c.closed) })
				}
			}
		}
	}
}

// Close implements common.Closable.
func (c *Channel) Close() error {
	c.lifecycle.Lock()
	defer c.lifecycle.Unlock()
	if c.channel == nil {
		return nil
	}
	close(c.closed)
	c.workers.Wait()
	c.channel = nil
	c.running = false

	c.access.Lock()
	defer c.access.Unlock()
	for _, sub := range c.subscribers {
		close(sub)
	}
	c.subscribers = nil
	return nil
}

// A message is delivered until its context or the channel is closed.
type channelMessage struct {
	context  context.Context
	message  interface{}
	deadline time.Time
}

func (c channelMessage) timeout() <-chan time.Time {
	if c.deadline.IsZero() {
		return nil
	}
	return time.After(time.Until(c.deadline))
}

func (c channelMessage) publish(publisher chan<- channelMessage, stop <-chan struct{}) {
	select {
	case publisher <- c:
	case <-c.timeout():
	case <-stop:
	case <-c.context.Done():
	}
}

func (c channelMessage) broadcast(subscriber chan<- interface{}, stop <-chan struct{}) {
	if !c.deadline.IsZero() && !time.Now().Before(c.deadline) {
		return
	}
	select {
	case subscriber <- c.message:
	case <-c.timeout():
	case <-stop:
	case <-c.context.Done():
	}
}
