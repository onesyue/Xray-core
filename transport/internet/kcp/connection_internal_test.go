package kcp

import (
	"context"
	"encoding/binary"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/signal"
)

type testCloser struct{ calls atomic.Int32 }

func (c *testCloser) Close() error { c.calls.Add(1); return nil }

func newTestConnection(closer io.Closer) *Connection {
	return NewConnection(ConnMetadata{}, io.Discard, closer, &Config{Mtu: 1350, Tti: 50, CwndMultiplier: 1})
}

func TestDataFrameBounds(t *testing.T) {
	for _, tc := range []struct {
		name           string
		size, declared int
		valid          bool
	}{
		{"empty with suffix", 1, 0, false}, {"short", 1, 2, false}, {"exact", buf.Size, buf.Size, true},
		{"oversize", buf.Size + 1, buf.Size + 1, false}, {"suffix", 2, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frame := make([]byte, DataSegmentOverhead+tc.size)
			frame[2] = byte(CommandData)
			binary.BigEndian.PutUint16(frame[16:], uint16(tc.declared))
			seg, tail := ReadSegment(frame)
			if seg != nil {
				defer seg.Release()
			}
			if (seg != nil) != tc.valid {
				t.Fatal("invalid frame classification")
			}
			if tc.valid && (len(tail) != tc.size-tc.declared || int(seg.ByteSize()) != DataSegmentOverhead+tc.declared) {
				t.Fatal("frame boundary mismatch")
			}
		})
	}
}

func TestTerminateOnce(t *testing.T) {
	closer := new(testCloser)
	c := newTestConnection(closer)
	c.Terminate()
	c.Terminate()
	c.SetState(StateReadyToClose)
	if closer.calls.Load() != 1 || c.State() != StateTerminated || c.Close() != ErrClosedConnection {
		t.Fatal("termination repeated or state regressed")
	}
}

func TestPeerTerminateDrainsRead(t *testing.T) {
	c := newTestConnection(new(testCloser))
	defer c.Terminate()
	c.SetReadDeadline(time.Now().Add(-time.Second))
	seg := NewDataSegment()
	seg.Data().Write([]byte("xy"))
	c.Input([]Segment{seg, &CmdOnlySegment{Cmd: CommandTerminate}})
	var b [1]byte
	for _, want := range []byte("xy") {
		if n, err := c.Read(b[:]); n != 1 || err != nil || b[0] != want {
			t.Fatal("missing buffered data")
		}
	}
	if _, err := c.Read(b[:]); err != io.EOF {
		t.Fatal("missing peer EOF")
	}
}

func TestPendingDeadlines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// An empty receiver and a full sender keep both I/O paths pending
		// without starting background packet or logging goroutines.
		c := &Connection{dataInput: signal.NewNotifier(), dataOutput: signal.NewNotifier(), mss: 1,
			receivingWorker: &ReceivingWorker{window: NewReceivingWindow()},
			sendingWorker:   &SendingWorker{closed: true}}

		result := make(chan error, 2)
		go func() { _, err := c.Read(make([]byte, 1)); result <- err }()
		go func() { _, err := c.Write(make([]byte, c.mss+1)); result <- err }()
		synctest.Wait()
		if len(result) != 0 {
			t.Fatal("expected pending operations")
		}
		c.SetDeadline(time.Now().Add(-time.Second))
		synctest.Wait()
		if len(result) != 2 {
			t.Fatal("deadline change did not wake both operations")
		}
		for range 2 {
			if <-result != ErrIOTimeout {
				t.Error("wrong deadline result")
			}
		}
	})
}

func TestSessionDiagnostics(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := DialKCP(ctx, net.Destination{}, nil); err != context.Canceled || DiagnosticsSnapshot() != (Diagnostics{}) {
		t.Fatal("canceled dial with diagnostics disabled")
	}
	SetDiagnosticsEnabled(true)
	defer SetDiagnosticsEnabled(false)
	if _, err := DialKCP(ctx, net.Destination{}, nil); err != context.Canceled {
		t.Fatal("canceled dial accepted")
	}
	c := newTestConnection(new(testCloser))
	defer c.Terminate()
	c.SetReadDeadline(time.Now().Add(-time.Second))
	if _, err := c.Read(make([]byte, 1)); err != ErrIOTimeout {
		t.Fatal("missing timeout")
	}

	w := NewSendingWindow(NewSegmentWriter(io.Discard), nil)
	defer w.Release()
	payload := buf.New()
	payload.Write([]byte("x"))
	w.Push(0, payload)
	w.Flush(1, 10, 1)
	w.Flush(10, 10, 1)
	first := DiagnosticsSnapshot()
	if first.Retransmits != 0 {
		t.Fatal("initial send counted as retransmission")
	}
	first.Opened++
	SetDiagnosticsEnabled(true)
	w.Flush(11, 10, 1)
	if c.Close() != nil || c.Close() != ErrClosedConnection {
		t.Fatal("close should succeed once")
	}
	c.Terminate()
	other := newTestConnection(new(testCloser))
	other.Terminate()
	if got := DiagnosticsSnapshot(); got != (Diagnostics{Enabled: true, Opened: 2, SetupFailures: 1, Retransmits: 1, Timeouts: 1, Closes: 1, Resets: 1}) {
		t.Fatalf("unexpected counters %+v", got)
	}
	SetDiagnosticsEnabled(false)
	if DiagnosticsSnapshot() != (Diagnostics{}) {
		t.Fatal("disable retained counters")
	}
}

func TestReceiveOwnership(t *testing.T) {
	c := newTestConnection(new(testCloser))
	w := c.receivingWorker
	pending, dropped := NewDataSegment(), NewDataSegment()
	pending.Number = 1
	dropped.Number = w.windowSize
	pending.Data().Write([]byte("x"))
	dropped.Data().Write([]byte("y"))
	w.ProcessSegment(pending)
	w.ProcessSegment(dropped)
	if dropped.payload != nil {
		t.Error("out-of-window segment retained")
	}
	c.Terminate()
	if len(w.window.cache) != 0 || pending.payload != nil {
		t.Error("termination retained queued segments")
	}
}

func TestConcurrentReceiveRemainder(t *testing.T) {
	c := newTestConnection(new(testCloser))
	defer c.Terminate()
	w := c.receivingWorker
	seg := NewDataSegment()
	seg.Data().Write([]byte("abcdefgh"))
	w.ProcessSegment(seg)
	var head [1]byte
	if w.Read(head[:]) != 1 {
		t.Fatal("missing prefix")
	}
	var wg sync.WaitGroup
	var n atomic.Int32
	for range 7 {
		wg.Go(func() { n.Add(int32(w.Read(make([]byte, 1)))) })
	}
	wg.Wait()
	if n.Load() != 7 {
		t.Fatal("lost or repeated buffered data")
	}
}

func TestElapsedSinceConcurrentUpdate(t *testing.T) {
	stamp := uint32(11)
	if elapsedSince(10, &stamp) >= 0 {
		t.Fatal("future timestamp treated as expired")
	}
	stamp = ^uint32(0) - 5
	if elapsedSince(4, &stamp) != 10 {
		t.Fatal("counter wrap changed interval")
	}
}
