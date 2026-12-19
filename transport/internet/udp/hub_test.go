package udp

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol/udp"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet/tcp/diagnostics"
)

type packetSocket struct {
	net.PacketConn
	read   int
	closes atomic.Int32
}

func (s *packetSocket) ReadFrom(b []byte) (int, net.Addr, error) {
	s.read++
	switch s.read {
	case 1:
		return 0, &net.UDPAddr{}, nil
	case 2:
		return 1, &net.UnixAddr{}, nil
	case 3, 4:
		return copy(b, "a"), &net.UDPAddr{IP: xnet.LocalHostIP.IP()}, nil
	default:
		return 0, nil, os.ErrDeadlineExceeded
	}
}
func (*packetSocket) WriteTo([]byte, net.Addr) (int, error) { return 0, syscall.ECONNRESET }
func (s *packetSocket) Close() error                        { s.closes.Add(1); return nil }

func TestHubQueueAndClose(t *testing.T) {
	var counters diagnostics.Counters
	s := new(packetSocket)
	h := &Hub{conn: s, cache: make(chan *udp.Packet, 1), counters: &counters}
	h.start()
	packet := <-h.Receive()
	if packet == nil || string(packet.Payload.Bytes()) != "a" || <-h.Receive() != nil {
		t.Fatal("incorrect datagram queue")
	}
	packet.Payload.Release()
	if _, err := h.WriteTo(nil, xnet.UDPDestination(xnet.LocalHostIP, 1)); err != syscall.ECONNRESET {
		t.Fatal("lost write error")
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { h.Close() })
	}
	wg.Wait()
	if s.closes.Load() != 1 || counters.Snapshot() != (diagnostics.Snapshot{Accepts: 1, AcceptErrors: 1, Timeouts: 1, Resets: 1, Closes: 1}) {
		t.Fatal("counted empty, invalid or dropped datagram, or repeated close")
	}
}

func TestUDPTransportCounters(t *testing.T) {
	var r diagnostics.Recorder
	ctx := diagnostics.WithRecorder(t.Context(), &r)
	h, err := ListenUDP(ctx, xnet.LocalHostIP, 0, nil)
	if err != nil {
		t.Fatal("local UDP listen failed")
	}
	defer h.Close()
	dest := xnet.UDPDestination(xnet.LocalHostIP, xnet.Port(h.Addr().(*net.UDPAddr).Port))
	c, err := dial(ctx, dest, nil)
	if err != nil {
		t.Fatal("local UDP dial failed")
	}
	c.Close()
	c.Close()
	h.Close()
	for p := range h.Receive() {
		p.Payload.Release()
	}
	if r.UDP.Snapshot() != (diagnostics.Snapshot{Dials: 1, Closes: 2}) {
		t.Fatal("local UDP close recorded as accept failure or repeated")
	}
}

type interruptReader struct{ count atomic.Int32 }

func (*interruptReader) ReadMultiBuffer() (buf.MultiBuffer, error) { return nil, io.EOF }
func (r *interruptReader) Interrupt()                              { r.count.Add(1) }

func TestTerminateOnce(t *testing.T) {
	reader := new(interruptReader)
	var cancels atomic.Int32
	entry := &connEntry{link: &transport.Link{Reader: reader}, cancel: func() { cancels.Add(1) }}
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(entry.terminate)
	}
	wg.Wait()
	if !entry.closed.Load() || cancels.Load() != 1 || reader.count.Load() != 1 {
		t.Fatal("duplicated termination")
	}
}

func TestDispatcherCancellationAndDrain(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	conn, err := DialDispatcher(ctx, nil)
	if err != nil {
		t.Fatal("unexpected dispatcher error")
	}
	d := conn.(*dispatcherConn)
	queue := func() *buf.Buffer {
		b := buf.New()
		b.WriteString("abc")
		d.callback(ctx, &udp.Packet{Source: xnet.UDPDestination(xnet.LocalHostIP, 9), Payload: b})
		return b
	}
	first := queue()
	cancel()
	var b [2]byte
	if n, _, err := conn.ReadFrom(b[:]); n != 2 || err != nil || string(b[:]) != "ab" || !first.IsEmpty() {
		t.Fatal("lost queued packet or leaked payload")
	}
	if _, _, err := conn.ReadFrom(nil); !errors.Is(err, io.EOF) {
		t.Fatal("cancellation ignored")
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { conn.Close() })
	}
	wg.Wait()
	if !queue().IsEmpty() || len(d.cache) != 0 {
		t.Fatal("queued packet after close")
	}
	if n, err := conn.WriteTo(b[:], nil); n != 0 || !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal("write after close succeeded")
	}
}

func TestClosedDispatcherReleasesPayload(t *testing.T) {
	d := NewDispatcher(nil, nil)
	d.RemoveRay()
	b := buf.New()
	b.WriteString("abc")
	d.Dispatch(t.Context(), xnet.UDPDestination(xnet.LocalHostDomain, 9), b)
	if !b.IsEmpty() {
		t.Fatal("rejected payload retained")
	}
}

type finalPacketRouter struct {
	routing.Dispatcher
	interruptReader
}

func (r *finalPacketRouter) Dispatch(context.Context, xnet.Destination) (*transport.Link, error) {
	return &transport.Link{Reader: r}, nil
}

func (*finalPacketRouter) ReadMultiBuffer() (buf.MultiBuffer, error) {
	b := buf.New()
	b.WriteString("last")
	return buf.MultiBuffer{b}, io.EOF
}

func TestDispatcherLastPacket(t *testing.T) {
	r := new(finalPacketRouter)
	conn, err := DialDispatcher(t.Context(), r)
	if err != nil {
		t.Fatal("dispatcher setup failed")
	}
	defer conn.Close()
	dest := xnet.UDPDestination(xnet.LocalHostIP, 1)
	c := conn.(*dispatcherConn)
	b := buf.New()
	b.WriteString("discard")
	c.dispatcher.Dispatch(c.ctx, dest, b)
	if !b.IsEmpty() {
		t.Fatal("missing writer retained payload")
	}
	var got [4]byte
	if n, _, err := conn.ReadFrom(got[:]); err != nil || n != 4 || string(got[:]) != "last" {
		t.Fatal("final packet discarded")
	}
	if _, _, err := conn.ReadFrom(got[:]); !errors.Is(err, io.EOF) {
		t.Fatal("missing EOF")
	}
}
