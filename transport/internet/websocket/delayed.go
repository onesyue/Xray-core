package websocket

import (
	"context"
	"io"
	"net"
	"os"
	"sync"
	"time"

	"github.com/xtls/xray-core/transport/internet/tcp/diagnostics"
)

// The first writer performs the dial. Never hold mu across dial or I/O:
// Close must be able to cancel either, even before the socket is published.
type delayDialConn struct {
	counters                    *diagnostics.Counters
	ctx                         context.Context
	cancel                      context.CancelCauseFunc
	limit                       uint32
	dial                        func(context.Context, []byte) (net.Conn, error)
	writeMu                     sync.Mutex
	mu                          sync.Mutex
	conn                        net.Conn
	closed                      bool
	dialing                     bool
	changed                     chan struct{}
	readDeadline, writeDeadline time.Time
	writeTimer                  *time.Timer
}

func newDelayDialConn(ctx context.Context, limit uint32, dial func(context.Context, []byte) (net.Conn, error)) *delayDialConn {
	ctx, cancel := context.WithCancelCause(ctx)
	return &delayDialConn{counters: diagnostics.WebSocket(ctx), ctx: ctx, cancel: cancel, limit: limit, dial: dial, changed: make(chan struct{})}
}

func (d *delayDialConn) LocalAddr() net.Addr {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.conn == nil {
		return nil
	}
	return d.conn.LocalAddr()
}

func (d *delayDialConn) RemoteAddr() net.Addr {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.conn == nil {
		return nil
	}
	return d.conn.RemoteAddr()
}

func (d *delayDialConn) Write(b []byte) (int, error) {
	d.writeMu.Lock()
	defer d.writeMu.Unlock()

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return 0, io.ErrClosedPipe
	}
	if conn := d.conn; conn != nil {
		d.mu.Unlock()
		return conn.Write(b)
	}
	if err := d.ctx.Err(); err != nil {
		d.mu.Unlock()
		return 0, err
	}
	if !d.writeDeadline.IsZero() && !time.Now().Before(d.writeDeadline) {
		d.mu.Unlock()
		d.counters.Error(os.ErrDeadlineExceeded)
		return 0, os.ErrDeadlineExceeded
	}
	d.dialing = true
	d.armWriteTimer()
	d.mu.Unlock()

	ed := b
	if uint64(len(ed)) > uint64(d.limit) {
		ed = nil
	}
	conn, err := d.dial(d.ctx, ed)
	d.mu.Lock()
	d.dialing = false
	if d.writeTimer != nil {
		d.writeTimer.Stop()
		d.writeTimer = nil
	}
	if d.closed {
		err = io.ErrClosedPipe
	} else if d.ctx.Err() != nil {
		err = context.Cause(d.ctx)
	} else if !d.writeDeadline.IsZero() && !time.Now().Before(d.writeDeadline) {
		err = os.ErrDeadlineExceeded
	}
	if err == nil && !d.readDeadline.IsZero() {
		err = conn.SetReadDeadline(d.readDeadline)
	}
	if err == nil && !d.writeDeadline.IsZero() {
		err = conn.SetWriteDeadline(d.writeDeadline)
	}
	d.counters.Dial(err)
	if err != nil {
		d.closed = true
		d.cancel(err)
		d.mu.Unlock()
		if conn != nil {
			conn.Close()
		}
		return 0, err
	}
	d.conn = conn
	close(d.changed)
	d.mu.Unlock()
	if ed != nil {
		return len(ed), nil
	}
	return conn.Write(b)
}

func (d *delayDialConn) Read(b []byte) (int, error) {
	for {
		d.mu.Lock()
		if d.closed {
			d.mu.Unlock()
			return 0, io.ErrClosedPipe
		}
		if conn := d.conn; conn != nil {
			d.mu.Unlock()
			return conn.Read(b)
		}
		changed, deadline := d.changed, d.readDeadline
		d.mu.Unlock()
		var timer *time.Timer
		var expired <-chan time.Time
		if !deadline.IsZero() {
			timer = time.NewTimer(time.Until(deadline))
			expired = timer.C
		}
		select {
		case <-d.ctx.Done():
			if timer != nil {
				timer.Stop()
			}
			return 0, io.ErrUnexpectedEOF
		case <-expired:
			d.mu.Lock()
			stale := changed != d.changed || d.conn != nil || d.closed
			d.mu.Unlock()
			if !stale {
				d.counters.Error(os.ErrDeadlineExceeded)
				return 0, os.ErrDeadlineExceeded
			}
		case <-changed:
			if timer != nil {
				timer.Stop()
			}
		}
	}
}

func (d *delayDialConn) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	d.cancel(io.ErrClosedPipe)
	conn := d.conn
	d.mu.Unlock()
	if conn != nil {
		return conn.Close()
	}
	return nil
}

// armWriteTimer is called under mu while the handshake is pending.
func (d *delayDialConn) armWriteTimer() {
	if d.writeTimer != nil {
		d.writeTimer.Stop()
		d.writeTimer = nil
	}
	if !d.writeDeadline.IsZero() {
		d.writeTimer = time.AfterFunc(time.Until(d.writeDeadline), func() {
			d.mu.Lock()
			defer d.mu.Unlock()
			if d.writeTimer != nil && !time.Now().Before(d.writeDeadline) {
				d.cancel(os.ErrDeadlineExceeded)
			}
		})
	}
}

func (d *delayDialConn) SetDeadline(t time.Time) error {
	if err := d.SetReadDeadline(t); err != nil {
		return err
	}
	return d.SetWriteDeadline(t)
}

func (d *delayDialConn) SetReadDeadline(t time.Time) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return io.ErrClosedPipe
	}
	if d.conn != nil {
		return d.conn.SetReadDeadline(t)
	}
	d.readDeadline = t
	close(d.changed)
	d.changed = make(chan struct{})
	return nil
}

func (d *delayDialConn) SetWriteDeadline(t time.Time) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return io.ErrClosedPipe
	}
	if d.conn != nil {
		return d.conn.SetWriteDeadline(t)
	}
	d.writeDeadline = t
	if d.dialing {
		d.armWriteTimer()
	}
	return nil
}
