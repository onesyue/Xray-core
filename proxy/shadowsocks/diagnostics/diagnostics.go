// Package diagnostics provides aggregate counters for protocol handlers.
// It does not retain contexts, errors, payloads, or connection metadata.
package diagnostics

import (
	"context"
	"errors"
	"io"
	"sync"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
)

// CloseReasons counts Process results. Clean includes EOF at a frame boundary.
type CloseReasons struct {
	Clean, Canceled, Timeout, Failed uint64
}

// Snapshot is a point-in-time value. A failed user match can also be an AEAD
// failure. Individual dropped datagrams do not count as session closes.
type Snapshot struct {
	DecodeErrors, AuthRejected, AEADErrors, ReplayErrors uint64
	TCP, UDP                                             CloseReasons
}

// Counters belongs to one diagnostic context. A nil receiver disables recording.
type Counters struct {
	mu       sync.Mutex
	snapshot Snapshot
}

func (c *Counters) Snapshot() Snapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.snapshot
}

type Event uint8

const (
	DecodeError Event = iota
	AuthRejected
	AEADError
	ReplayError
)

func (c *Counters) Record(event Event) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	switch event {
	case DecodeError:
		c.snapshot.DecodeErrors++
	case AuthRejected:
		c.snapshot.AuthRejected++
	case AEADError:
		c.snapshot.AEADErrors++
	case ReplayError:
		c.snapshot.ReplayErrors++
	}
}

// Closed records a single outcome without inspecting error text.
func (c *Counters) Closed(network net.Network, err error) {
	if c == nil {
		return
	}
	var timeout interface{ Timeout() bool }
	var reason CloseReasons
	switch {
	case err == nil || err == io.EOF:
		reason.Clean = 1
	case errors.Is(err, context.Canceled):
		reason.Canceled = 1
	case errors.Is(err, context.DeadlineExceeded) || errors.As(err, &timeout) && timeout.Timeout():
		reason.Timeout = 1
	default:
		reason.Failed = 1
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	dst := &c.snapshot.TCP
	if network == net.Network_UDP {
		dst = &c.snapshot.UDP
	}
	dst.Clean += reason.Clean
	dst.Canceled += reason.Canceled
	dst.Timeout += reason.Timeout
	dst.Failed += reason.Failed
}

// ReaderFunc adapts a per-session decoder without changing public reader types.
type ReaderFunc func() (buf.MultiBuffer, error)

func (f ReaderFunc) ReadMultiBuffer() (buf.MultiBuffer, error) { return f() }
