// Package diagnostics provides fixed, unlabelled transport counters.
// No connection identifiers, error strings or request data are retained.
package diagnostics

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"sync/atomic"
)

// Snapshot is a copy of cumulative, independently sampled counters.
// A failure is counted at each participating transport layer.
type Snapshot struct {
	HandshakeCanceled, HandshakeTimeout, HandshakeEOF       uint64
	HandshakeCertificate, HandshakeRejected, HandshakeOther uint64
	IdleCloses, EOFCloses, FramingErrors, Fallbacks         uint64
}

// Counters is owned by a single transport. Its zero value is disabled.
type Counters struct {
	enabled                                                   atomic.Bool
	canceled, timeout, earlyEOF, certificate, rejected, other atomic.Uint64
	idle, eof, framing, fallback                              atomic.Uint64
}

func (c *Counters) SetEnabled(enabled bool) { c.enabled.Store(enabled) }
func (c *Counters) Enabled() bool           { return c.enabled.Load() }

func (c *Counters) Snapshot() Snapshot {
	return Snapshot{
		HandshakeCanceled: c.canceled.Load(), HandshakeTimeout: c.timeout.Load(),
		HandshakeEOF: c.earlyEOF.Load(), HandshakeCertificate: c.certificate.Load(),
		HandshakeRejected: c.rejected.Load(), HandshakeOther: c.other.Load(),
		IdleCloses: c.idle.Load(), EOFCloses: c.eof.Load(),
		FramingErrors: c.framing.Load(), Fallbacks: c.fallback.Load(),
	}
}

func (c *Counters) HandshakeError(err error) {
	if err == nil || !c.Enabled() {
		return
	}
	var timeout net.Error
	var verification *tls.CertificateVerificationError
	var authority x509.UnknownAuthorityError
	var hostname x509.HostnameError
	var invalid x509.CertificateInvalidError
	var header tls.RecordHeaderError
	switch {
	case errors.Is(err, context.Canceled):
		c.canceled.Add(1)
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &timeout) && timeout.Timeout():
		c.timeout.Add(1)
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		c.earlyEOF.Add(1)
	case errors.As(err, &verification), errors.As(err, &authority), errors.As(err, &hostname), errors.As(err, &invalid):
		c.certificate.Add(1)
	case errors.As(err, &header):
		c.rejected.Add(1)
	default:
		c.other.Add(1)
	}
}

func (c *Counters) Rejected() {
	if c.Enabled() {
		c.rejected.Add(1)
	}
}

func (c *Counters) FramingError() {
	if c.Enabled() {
		c.framing.Add(1)
	}
}

func (c *Counters) Fallback() {
	if c.Enabled() {
		c.fallback.Add(1)
	}
}

func (c *Counters) IdleClose() {
	if c.Enabled() {
		c.idle.Add(1)
	}
}

// Stream counts a peer EOF once. A read timeout is recoverable, so only
// count it as an idle close if the stream is closed without a later read.
type Stream struct {
	state atomic.Uint32
}

const (
	active = iota
	timedOut
	ended
)

func (s *Stream) Read(c *Counters, err error) {
	if !c.Enabled() {
		return
	}
	if err == nil {
		if s.state.Load() == timedOut {
			s.state.CompareAndSwap(timedOut, active)
		}
		return
	}
	var timeout net.Error
	switch {
	case errors.Is(err, io.EOF):
		if s.state.Swap(ended) != ended {
			c.eof.Add(1)
		}
	case errors.As(err, &timeout) && timeout.Timeout():
		s.state.CompareAndSwap(active, timedOut)
	default:
		if s.state.Swap(ended) != ended && errors.Is(err, io.ErrUnexpectedEOF) {
			c.framing.Add(1)
		}
	}
}

func (s *Stream) Close(c *Counters) {
	if s.state.Swap(ended) == timedOut {
		c.IdleClose()
	}
}
