package diagnostics

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
)

func TestCountersOptIn(t *testing.T) {
	var c Counters
	events := func() {
		for _, err := range []error{context.Canceled, context.DeadlineExceeded, io.EOF, io.ErrUnexpectedEOF,
			x509.UnknownAuthorityError{}, tls.RecordHeaderError{}, errors.New("synthetic")} {
			c.HandshakeError(fmt.Errorf("wrapped: %w", err))
		}
		c.HandshakeError(nil)
		c.Fallback()
		c.Rejected()
		c.FramingError()
		c.IdleClose()
		var stream Stream
		stream.Read(&c, io.EOF)
		stream.Read(&c, io.EOF)
		stream.Close(&c)
	}
	events()
	if c.Snapshot() != (Snapshot{}) {
		t.Fatal("collection enabled by default")
	}
	c.SetEnabled(true)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			events()
			_ = c.Snapshot()
		})
	}
	wg.Wait()
	c.SetEnabled(false)
	events()
	want := Snapshot{
		HandshakeCanceled: 16, HandshakeTimeout: 16, HandshakeEOF: 32,
		HandshakeCertificate: 16, HandshakeRejected: 32, HandshakeOther: 16,
		FramingErrors: 16, IdleCloses: 16, EOFCloses: 16, Fallbacks: 16,
	}
	got := c.Snapshot()
	if got != want {
		t.Fatalf("snapshot = %+v", got)
	}
	got.Fallbacks++
	if c.Snapshot() != want {
		t.Fatal("snapshot exposed mutable state")
	}
}

func TestStreamTimeoutRecovery(t *testing.T) {
	var c Counters
	c.SetEnabled(true)
	var recovered, idle, truncated Stream
	recovered.Read(&c, context.DeadlineExceeded)
	recovered.Read(&c, nil)
	recovered.Close(&c)
	if c.Snapshot().IdleCloses != 0 {
		t.Fatal("counted recovered timeout")
	}
	idle.Read(&c, context.DeadlineExceeded)
	idle.Close(&c)
	idle.Close(&c)
	truncated.Read(&c, io.ErrUnexpectedEOF)
	truncated.Read(&c, io.ErrUnexpectedEOF)
	if c.Snapshot() != (Snapshot{IdleCloses: 1, FramingErrors: 1}) {
		t.Fatal("incorrect end classification")
	}
}
