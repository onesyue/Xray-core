package diagnostics

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"reflect"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
)

func TestRecorderOptInAndIsolation(t *testing.T) {
	ctx := t.Context()
	socket := new(testSocket)
	for _, c := range []*Counters{TCP(ctx), UDP(ctx), WebSocket(ctx)} {
		c.Dial(nil)
		c.Accept(nil)
		c.Close(nil)
		if c != nil || c.Snapshot() != (Snapshot{}) || c.Track(socket) != socket {
			t.Fatal("collection enabled by default")
		}
	}
	var recorder Recorder
	ctx = WithRecorder(ctx, &recorder)
	TCP(ctx).Dial(nil)
	UDP(ctx).Accept(nil)
	WebSocket(ctx).Close(nil)
	if recorder.TCP.Snapshot() != (Snapshot{Dials: 1}) ||
		recorder.UDP.Snapshot() != (Snapshot{Accepts: 1}) ||
		recorder.WebSocket.Snapshot() != (Snapshot{Closes: 1}) {
		t.Fatal("transport counters mixed")
	}
	for _, field := range reflect.VisibleFields(reflect.TypeOf(Snapshot{})) {
		if field.Type.Kind() != reflect.Uint64 {
			t.Fatal("non-numeric snapshot field")
		}
	}
}

func TestConcurrentSnapshots(t *testing.T) {
	var c Counters
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			c.Dial(fmt.Errorf("dial: %w", context.DeadlineExceeded))
			c.Accept(&net.OpError{Op: "accept", Err: syscall.ECONNRESET})
			c.Error(context.Canceled)
			c.Error(io.EOF)
			c.Error(errors.New("timeout reset"))
			c.Error(net.ErrClosed)
			c.Dial(nil)
			c.Accept(nil)
			c.Close(nil)
			_ = c.Snapshot()
		})
	}
	wg.Wait()
	want := Snapshot{Dials: 32, DialErrors: 32, Accepts: 32, AcceptErrors: 32, Timeouts: 32, Resets: 32, Closes: 32}
	if got := c.Snapshot(); got != want {
		t.Fatalf("unexpected counters %+v", got)
	}
}

type testSocket struct {
	net.Conn
	closes atomic.Int32
}

func (*testSocket) Read([]byte) (int, error)               { return 0, os.ErrDeadlineExceeded }
func (*testSocket) Write([]byte) (int, error)              { return 0, syscall.ECONNRESET }
func (*testSocket) ReadFrom([]byte) (int, net.Addr, error) { return 0, nil, os.ErrDeadlineExceeded }
func (*testSocket) WriteTo([]byte, net.Addr) (int, error)  { return 0, syscall.ECONNRESET }
func (s *testSocket) Close() error                         { s.closes.Add(1); return io.ErrClosedPipe }

func TestTrackedSocket(t *testing.T) {
	var c Counters
	socket := new(testSocket)
	conn := c.Track(socket)
	packet, ok := conn.(net.PacketConn)
	if !ok {
		t.Fatal("lost packet interface")
	}
	_, r := conn.Read(nil)
	_, w := conn.Write(nil)
	_, _, pr := packet.ReadFrom(nil)
	_, pw := packet.WriteTo(nil, nil)
	if r != os.ErrDeadlineExceeded || w != syscall.ECONNRESET || pr != r || pw != w {
		t.Fatal("changed underlying errors")
	}
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			if conn.Close() != io.ErrClosedPipe {
				t.Error("changed close error")
			}
		})
	}
	wg.Wait()
	if socket.closes.Load() != 1 || c.Snapshot() != (Snapshot{Timeouts: 2, Resets: 2, Closes: 1}) {
		t.Fatal("incorrect observed I/O")
	}
	if _, ok := c.Track(new(net.TCPConn)).(tcpSocket); !ok {
		t.Fatal("lost TCP socket operations")
	}
	if _, ok := c.Track(new(net.UDPConn)).(syscall.Conn); !ok {
		t.Fatal("lost UDP raw socket")
	}
}
