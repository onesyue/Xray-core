// Package diagnostics keeps the mutating side of VMess counters private to VMess.
package diagnostics

import (
	"context"
	"errors"
	"io"
	"sync"
)

// Snapshot contains only totals. Auth counts inbound identity matches.
// Headers count decoded requests and responses, including failed attempts.
// Each handler return contributes exactly one session outcome.
type Snapshot struct {
	AuthAccepted, AuthRejected                     uint64
	HeadersAccepted, HeadersRejected               uint64
	SessionsCompleted, SessionsEOF, SessionsFailed uint64
}

type key struct{}

type Counters struct {
	mu     sync.Mutex
	counts Snapshot
}

func WithCounters(ctx context.Context) (context.Context, func() Snapshot) {
	c := new(Counters)
	return context.WithValue(ctx, key{}, c), func() Snapshot {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.counts
	}
}

func FromContext(ctx context.Context) *Counters {
	c, _ := ctx.Value(key{}).(*Counters)
	return c
}

func (c *Counters) Auth(matched bool) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if matched {
		c.counts.AuthAccepted++
	} else {
		c.counts.AuthRejected++
	}
}

func (c *Counters) Header(err error) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil {
		c.counts.HeadersAccepted++
	} else {
		c.counts.HeadersRejected++
	}
}

func (c *Counters) Finish(err error) {
	if c == nil {
		return
	}
	eof := errors.Is(err, io.EOF)
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case err == nil:
		c.counts.SessionsCompleted++
	case eof:
		c.counts.SessionsEOF++
	default:
		c.counts.SessionsFailed++
	}
}
