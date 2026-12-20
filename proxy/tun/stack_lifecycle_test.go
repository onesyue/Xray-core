package tun

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
)

func checkClose(t *testing.T, c io.Closer) {
	t.Helper()
	if err := c.Close(); err != nil {
		t.Error(err)
	}
}

func TestStackCloseStopsInput(t *testing.T) {
	p, l := newPeer(t, "10.0.0.1:1234", "10.0.0.2:80")
	defer checkClose(t, l)
	s, err := NewStack(context.Background(), StackOptions{Tun: l, MTU: testMTU}, handler(echo))
	if err != nil {
		t.Fatal(err)
	}
	if s.(*stack).diagnostics != nil {
		t.Fatal("diagnostics enabled by default")
	}
	if n := testing.AllocsPerRun(100, func() { s.Input(nil) }); n != 0 {
		t.Fatalf("disabled input diagnostics allocated %g times", n)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s.Input(ping(p.src.Addr(), p.dst.Addr()))
	if len(p.sent) != 0 {
		t.Error("closed stack answered a ping")
	}
	if err := s.Start(); err != io.ErrClosedPipe {
		t.Errorf("start after close returned %v", err)
	}
}

func TestStackDiagnosticSessions(t *testing.T) {
	ctx, snapshot := WithDiagnostics(context.Background())
	_, isolated := WithDiagnostics(ctx)
	p, l := newPeer(t, "10.0.0.1:1234", "10.0.0.2:80")
	l.segments = true
	l.wrong = t.Error
	defer checkClose(t, l)
	conns := make(chan accepted, 2)
	options := StackOptions{Tun: l, MTU: testMTU, Addresses: []netip.Addr{p.dst.Addr(), netip.MustParseAddr("fd00::2")}}
	s, err := NewStack(ctx, options, handler(accept(conns)))
	if err != nil {
		t.Fatal(err)
	}
	defer checkClose(t, s)
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	p.connect(nil)
	tcp := take(t, conns).conn
	defer checkClose(t, tcp)
	// Direct Input may run alongside a segmented reader. Its backing array
	// belongs to the caller, even when the payload is large enough to keep.
	data := bytes.Repeat([]byte{42}, buf.Size+1)
	b := p.bytes(p.seq, tcpAck, nil, data)
	s.Input(b)
	clear(b)
	read(t, tcp, string(data))
	s.Input(udpPacket(p.src, p.dst, []byte("one")))
	udp := take(t, conns).conn
	defer checkClose(t, udp)
	read(t, udp, "one")
	s.Input(udpPacket(p.src, p.dst, []byte("two")))
	read(t, udp, "two")
	socket, err := s.DialUDP()
	if err != nil {
		t.Fatal(err)
	}
	defer checkClose(t, socket)
	if got := snapshot(); got != (DiagnosticSnapshot{ActiveSessions: 3, RunningStacks: 1, StackStarts: 1}) {
		t.Fatalf("TCP, UDP flow and dual-stack socket counted as %+v", got)
	}
	if err := socket.Close(); err != nil || snapshot().ActiveSessions != 2 {
		t.Fatalf("closing socket returned %v, snapshot %+v", err, snapshot())
	}
	done := make(chan error, 2)
	go func() { _, err := tcp.Read(make([]byte, 1)); done <- err }()
	go func() { _, err := udp.Read(make([]byte, 1)); done <- err }()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		select {
		case err := <-done:
			if err != io.ErrClosedPipe && err != io.EOF {
				t.Fatalf("read after shutdown returned %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("shutdown did not wake readers")
		}
	}
	s.Input(udpPacket(p.src, p.dst, nil))
	if got := snapshot(); got != (DiagnosticSnapshot{DroppedPackets: 1, StackStarts: 1, StackCloses: 1}) || isolated() != (DiagnosticSnapshot{}) {
		t.Fatalf("after shutdown got %+v, isolated %+v", got, isolated())
	}
}

func TestStackUDPQueueDrops(t *testing.T) {
	ctx, snapshot := WithDiagnostics(t.Context())
	p, l := newPeer(t, "10.0.0.1:1234", "10.0.0.2:53")
	defer checkClose(t, l)
	conns := make(chan accepted, 1)
	s, err := NewStack(ctx, StackOptions{Tun: l, MTU: testMTU}, handler(accept(conns)))
	if err != nil {
		t.Fatal(err)
	}
	defer checkClose(t, s)
	b := udpPacket(p.src, p.dst, []byte{1})
	for range udpQueueLimit + 1 {
		s.Input(b)
	}
	u := take(t, conns).conn
	defer checkClose(t, u)
	if got := snapshot(); got != (DiagnosticSnapshot{ActiveSessions: 1, DroppedPackets: 1}) {
		t.Fatalf("full UDP queue counted as %+v", got)
	}
}

func TestConcurrentStackShutdown(t *testing.T) {
	ctx, snapshot := WithDiagnostics(context.Background())
	p, l := newPeer(t, "10.0.0.1:80", "10.0.0.2:1234")
	l.segments = true
	defer checkClose(t, l)
	opts := StackOptions{Tun: l, MTU: testMTU, Addresses: []netip.Addr{p.dst.Addr()}}
	made, err := NewStack(ctx, opts, handler(echo))
	if err != nil {
		t.Fatal(err)
	}
	s := made.(*stack)
	defer checkClose(t, s)
	pending := dial(ctx, s, p.src)
	p.packet() // the dial is waiting for a SYN-ACK
	if got := snapshot().ActiveSessions; got != 0 {
		t.Fatalf("counted %d unestablished sessions", got)
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := s.Start(); err != nil && err != io.ErrClosedPipe {
				t.Error(err)
			}
			s.Input(nil)
			src := netip.AddrPortFrom(p.src.Addr(), uint16(2000+i))
			s.Input(udpPacket(src, p.dst, []byte{1}))
			conn, err := s.DialUDP()
			if err == nil {
				defer checkClose(t, conn)
			} else if err != io.ErrClosedPipe {
				t.Error(err)
			}
			_ = snapshot()
			if err := s.Close(); err != nil {
				t.Error(err)
			}
			if got := snapshot().ActiveSessions; got != 0 {
				t.Errorf("%d sessions after Close", got)
			}
		}()
	}
	close(start)
	wg.Wait()
	select {
	case result := <-pending:
		if result.err != io.ErrClosedPipe || result.conn != nil {
			t.Fatalf("pending dial after close returned %+v", result)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("pending dial did not return")
	}
	if got := snapshot(); got.DroppedPackets < 32 || got.InvalidPackets != 0 || got.TruncatedPackets > 32 ||
		got.StackStarts != 1 || got.StackCloses != 1 || got.RunningStacks != 0 {
		t.Fatalf("concurrent snapshot %+v", got)
	}
	if len(s.udp.udpConns) != 0 || len(s.sockets) != 0 || len(s.conns) != 0 || s.opening.Load() != 0 {
		t.Fatal("shutdown left connections or sockets registered")
	}
}

func TestStackReaderFailureClosesSockets(t *testing.T) {
	ctx, snapshot := WithDiagnostics(t.Context())
	l := newLink()
	s, err := NewStack(ctx, StackOptions{Tun: l, MTU: testMTU, Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.1")}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer checkClose(t, s)
	for range 2 {
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
	}
	u, err := s.DialUDP()
	if err != nil {
		t.Fatal(err)
	}
	checkClose(t, u)
	checkClose(t, u)
	if _, err := u.WriteTo(nil, u.LocalAddr()); err != net.ErrClosed {
		t.Fatalf("write on closed socket returned %v", err)
	}
	u, err = s.DialUDP()
	if err != nil {
		t.Fatal(err)
	}
	checkClose(t, l)
	done := make(chan error, 1)
	go func() { _, _, err := u.ReadFrom(nil); done <- err }()
	select {
	case err := <-done:
		if err != net.ErrClosed {
			t.Fatalf("device failure returned %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("device failure did not wake socket")
	}
	checkClose(t, s)
	if got := snapshot(); got != (DiagnosticSnapshot{StackStarts: 1, StackCloses: 1, ReadErrors: 1}) {
		t.Fatalf("reader failure counted as %+v", got)
	}
}

func TestShutdownWakesTCPWriters(t *testing.T) {
	p, l := newPeer(t, "10.0.0.1:1234", "10.0.0.2:80")
	conns := make(chan accepted, 1)
	s := newTestStack(t, l, accept(conns))
	p.connect(nil)
	conn := take(t, conns).conn
	defer checkClose(t, conn)
	// Withhold acknowledgments so neither write can finish before Close.
	done := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := conn.Write(make([]byte, 1<<16))
			done <- err
		}()
	}
	p.packet()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		select {
		case err := <-done:
			if err != io.ErrClosedPipe {
				t.Fatalf("writer returned %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("writer did not exit on shutdown")
		}
	}
}

func TestSegmentPayloadStartsInSecondBuffer(t *testing.T) {
	p, l := newPeer(t, "[fd00::1]:1234", "[fd00::2]:80")
	l.segments = true
	conns := make(chan accepted, 1)
	newTestStack(t, l, accept(conns))
	p.connect(nil)
	conn := take(t, conns).conn
	defer checkClose(t, conn)

	// Fill the first buffer with IPv6, destination options and the TCP header.
	data := bytes.Repeat([]byte{42}, tcpKept)
	packet := p.bytes(p.seq, tcpAck, []byte{1, 1, 0, 0}, data)
	ext := make([]byte, buf.Size-(len(packet)-len(data)))
	for off := 0; off < len(ext); {
		n := min(2048, len(ext)-off)
		ext[off], ext[off+1] = 60, byte(n/8-1)
		off += n
		if off == len(ext) {
			ext[off-n] = protoTCP
		}
	}
	b := append(packet[:ipv6HeaderSize:ipv6HeaderSize], ext...)
	b = append(b, packet[ipv6HeaderSize:]...)
	b[6] = 60
	setIPLength(b[:ipv6HeaderSize], len(b))
	l.in <- b
	if ack := p.receive().ack; ack != p.seq+uint32(len(data)) {
		t.Fatalf("acknowledged %d bytes, want %d", ack-p.seq, len(data))
	}
	read(t, conn, string(data))
}
