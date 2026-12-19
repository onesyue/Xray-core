package websocket

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/transport/internet/tcp/diagnostics"
)

type delayedSocket struct {
	net.Conn
	readBy, writeBy time.Time
	closes, writes  atomic.Int32
}

func (s *delayedSocket) SetReadDeadline(t time.Time) error  { s.readBy = t; return nil }
func (s *delayedSocket) SetWriteDeadline(t time.Time) error { s.writeBy = t; return nil }
func (s *delayedSocket) Write(b []byte) (int, error)        { s.writes.Add(1); return len(b), nil }
func (s *delayedSocket) Read(b []byte) (int, error)         { return copy(b, "x"), nil }
func (s *delayedSocket) Close() error                       { s.closes.Add(1); return nil }

func TestDelayedEarlyDataBoundary(t *testing.T) {
	for _, tc := range []struct {
		name, payload, early string
		writes               int32
	}{
		{"at limit", "abc", "abc", 0},
		{"over limit", "abcd", "", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var socket delayedSocket
			d := newDelayDialConn(t.Context(), 3, func(ctx context.Context, ed []byte) (net.Conn, error) {
				if string(ed) != tc.early {
					t.Error("incorrect early data")
				}
				return &socket, nil
			})
			defer d.Close()
			if d.LocalAddr() != nil || d.RemoteAddr() != nil {
				t.Fatal("address before dial")
			}
			deadline := time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)
			if err := d.SetDeadline(deadline); err != nil {
				t.Fatal("pre-dial deadline failed")
			}
			n, err := d.Write([]byte(tc.payload))
			if err != nil || n != len(tc.payload) || socket.writes.Load() != tc.writes || socket.readBy != deadline || socket.writeBy != deadline {
				t.Fatal("lost deadline or duplicated first frame")
			}
		})
	}
}

func TestDelayedConcurrentFirstWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var socket delayedSocket
		var calls atomic.Int32
		release := make(chan struct{})
		started := make(chan struct{})
		d := newDelayDialConn(t.Context(), 1, func(ctx context.Context, ed []byte) (net.Conn, error) {
			if calls.Add(1) == 1 {
				close(started)
			}
			<-release
			return &socket, nil
		})
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				if _, err := d.Read(make([]byte, 1)); err != nil {
					t.Error("reader not released")
				}
			})
			wg.Go(func() {
				if _, err := d.Write([]byte("x")); err != nil {
					t.Error("writer failed")
				}
			})
		}
		<-started
		close(release)
		wg.Wait()
		for range 8 {
			wg.Go(func() { d.Close() })
		}
		wg.Wait()
		if calls.Load() != 1 || socket.writes.Load() != 7 || socket.closes.Load() != 1 {
			t.Fatal("duplicated dial, payload or close")
		}
	})
}

func TestDelayedCloseDuringDial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var socket delayedSocket
		d := newDelayDialConn(t.Context(), 2, func(ctx context.Context, ed []byte) (net.Conn, error) {
			<-ctx.Done()
			return &socket, nil
		})
		var wg sync.WaitGroup
		wg.Go(func() {
			if _, err := d.Write([]byte("x")); !errors.Is(err, io.ErrClosedPipe) {
				t.Error("late connection published")
			}
		})
		wg.Go(func() {
			if _, err := d.Read(nil); err == nil {
				t.Error("reader not canceled")
			}
		})
		synctest.Wait()
		d.Close()
		wg.Wait()
		if socket.closes.Load() != 1 || d.LocalAddr() != nil || d.SetDeadline(time.Time{}) == nil {
			t.Fatal("late socket leaked or used")
		}
	})
}

func TestDelayedDeadlines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var r diagnostics.Recorder
		ctx := diagnostics.WithRecorder(t.Context(), &r)
		d := newDelayDialConn(ctx, 1, func(ctx context.Context, ed []byte) (net.Conn, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
		defer d.Close()
		var wg sync.WaitGroup
		wg.Go(func() {
			if _, err := d.Read(nil); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Error("waiting read ignored deadline")
			}
		})
		synctest.Wait()
		d.SetDeadline(time.Now())
		wg.Wait()
		if _, err := d.Write(nil); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatal("expired write dialed")
		}
		d.SetDeadline(time.Time{})
		wg.Go(func() {
			if _, err := d.Write(nil); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Error("handshake ignored deadline")
			}
		})
		synctest.Wait()
		d.SetWriteDeadline(time.Now().Add(time.Second))
		wg.Wait()
		if r.WebSocket.Snapshot() != (diagnostics.Snapshot{DialErrors: 1, Timeouts: 3}) {
			t.Fatal("incorrect deferred timeouts")
		}
	})
}
