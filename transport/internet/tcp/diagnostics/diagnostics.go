// Package diagnostics provides opt-in, context-scoped transport counters.
// Pass WithRecorder(ctx, &r) to dialers and listeners, then read e.g.
// r.WebSocket.Snapshot(). The zero value of Recorder is ready for use.
package diagnostics

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"syscall"
)

// Recorder groups independent counters. Do not copy it after first use.
type Recorder struct {
	TCP, UDP, WebSocket Counters
}

type recorderKey struct{}

// WithRecorder enables collection for operations started with the returned
// context. Connections keep their counters, not the context or its values.
func WithRecorder(ctx context.Context, r *Recorder) context.Context {
	return context.WithValue(ctx, recorderKey{}, r)
}

func TCP(ctx context.Context) *Counters {
	if r, _ := ctx.Value(recorderKey{}).(*Recorder); r != nil {
		return &r.TCP
	}
	return nil
}

func UDP(ctx context.Context) *Counters {
	if r, _ := ctx.Value(recorderKey{}).(*Recorder); r != nil {
		return &r.UDP
	}
	return nil
}

func WebSocket(ctx context.Context) *Counters {
	if r, _ := ctx.Value(recorderKey{}).(*Recorder); r != nil {
		return &r.WebSocket
	}
	return nil
}

// Snapshot contains cumulative event counts. Dials and accepts count successful
// operations at the TCP socket or WebSocket handshake boundary. UDP counts
// socket dials and datagrams admitted to the hub queue.
// Timeouts and resets classify failed operations, including I/O. Closes count
// the first local close of each connection, listener or hub.
type Snapshot struct {
	Dials, DialErrors, Accepts, AcceptErrors, Timeouts, Resets, Closes uint64
}

// Counters retains only numbers. A nil receiver disables collection.
type Counters struct {
	dials, dialErrors, accepts, acceptErrors, timeouts, resets, closes atomic.Uint64
}

// Snapshot loads each field atomically. Concurrent events may span snapshots.
func (c *Counters) Snapshot() Snapshot {
	if c == nil {
		return Snapshot{}
	}
	return Snapshot{
		Dials: c.dials.Load(), DialErrors: c.dialErrors.Load(),
		Accepts: c.accepts.Load(), AcceptErrors: c.acceptErrors.Load(),
		Timeouts: c.timeouts.Load(), Resets: c.resets.Load(), Closes: c.closes.Load(),
	}
}

func (c *Counters) Dial(err error) {
	if c == nil {
		return
	}
	if err != nil {
		c.dialErrors.Add(1)
		c.Error(err)
		return
	}
	c.dials.Add(1)
}

func (c *Counters) Accept(err error) {
	if c == nil {
		return
	}
	if err != nil {
		c.acceptErrors.Add(1)
		c.Error(err)
		return
	}
	c.accepts.Add(1)
}

func (c *Counters) Error(err error) {
	if c == nil || err == nil {
		return
	}
	var timeout net.Error
	if errors.Is(err, syscall.ECONNRESET) {
		c.resets.Add(1)
	} else if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &timeout) && timeout.Timeout()) {
		c.timeouts.Add(1)
	}
}

func (c *Counters) Close(err error) {
	if c != nil {
		c.closes.Add(1)
		c.Error(err)
	}
}
