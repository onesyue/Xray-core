package tun

import (
	"io"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
)

func TestUDPReplyAfterClose(t *testing.T) {
	var writes int
	u := newUdpConnectionHandler(func(net.Conn, net.Destination) {}, func([]byte, net.Destination, net.Destination) error {
		writes++
		return nil
	})
	src := net.UDPDestination(net.LocalHostIP, 1234)
	dst := net.UDPDestination(net.LocalHostIP, 53)
	u.HandlePacket(src, dst, buf.New())
	old := u.udpConns[src]
	if err := old.WriteMultiBuffer(buf.MultiBuffer{nil, buf.New()}); err == nil {
		t.Fatal("accepted missing UDP buffer")
	}
	b := buf.New()
	b.UDP = &net.Destination{}
	if err := old.WriteMultiBuffer(buf.MultiBuffer{b, buf.New()}); err == nil {
		t.Fatal("accepted missing UDP address")
	}
	checkClose(t, old)
	u.HandlePacket(src, dst, buf.New())
	current := u.udpConns[src]
	defer checkClose(t, current)
	checkClose(t, old)
	if _, err := old.Write(nil); err != io.ErrClosedPipe {
		t.Fatalf("old flow write returned %v", err)
	}
	if err := old.WriteMultiBuffer(buf.MultiBuffer{buf.New()}); err != io.ErrClosedPipe {
		t.Fatalf("old flow batch returned %v", err)
	}
	if _, err := current.Write(nil); err != nil || writes != 1 {
		t.Fatalf("replacement write returned %v, total writes %d", err, writes)
	}
}

// BenchmarkUDPNewSession measures what one new UDP flow costs the
// inbound while it stays open: QUIC and DNS open many short flows, and each
// one lives until the connection idle timeout.
func BenchmarkUDPNewSession(b *testing.B) {
	u := newUdpConnectionHandler(func(conn net.Conn, dest net.Destination) {}, nil)
	dst := net.UDPDestination(net.ParseAddress("1.1.1.1"), 443)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		src := net.UDPDestination(net.IPAddress([]byte{10, byte(i >> 16), byte(i >> 8), byte(i)}), net.Port(1024+i%60000))
		u.HandlePacket(src, dst, &buf.Buffer{})
	}
}

func TestPacketQueueOrderAndClose(t *testing.T) {
	q := newPacketQueue(udpQueueLimit)
	for i := 0; i < 3; i++ {
		b := buf.New()
		b.WriteByte(byte(i))
		if !q.push(b) {
			t.Fatalf("push %d rejected", i)
		}
	}
	for i := 0; i < 3; i++ {
		b, ok := q.pop()
		if !ok || b.Byte(0) != byte(i) {
			t.Fatalf("pop %d: got %v, %v", i, b, ok)
		}
		b.Release()
	}
	q.close()
	if _, ok := q.pop(); ok {
		t.Fatal("pop after close returned a packet")
	}
	if q.push(&buf.Buffer{}) {
		t.Fatal("push after close accepted")
	}
}

func TestPacketQueueLimit(t *testing.T) {
	q := newPacketQueue(udpQueueLimit)
	for i := 0; i < udpQueueLimit; i++ {
		if !q.push(&buf.Buffer{}) {
			t.Fatalf("push %d rejected below the limit", i)
		}
	}
	if q.push(&buf.Buffer{}) {
		t.Fatal("push above the limit accepted")
	}
}

func TestPacketQueueCloseUnblocksReader(t *testing.T) {
	q := newPacketQueue(udpQueueLimit)
	done := make(chan bool)
	go func() {
		_, ok := q.pop()
		done <- ok
	}()
	q.close()
	select {
	case ok := <-done:
		if ok {
			t.Fatal("blocked pop returned a packet after close")
		}
	case <-time.After(time.Second):
		t.Fatal("close did not wake the reader")
	}
}

func TestPacketQueueDropsDrainedStorage(t *testing.T) {
	q := newPacketQueue(udpQueueLimit)
	for i := 0; i < 100; i++ {
		q.push(&buf.Buffer{})
	}
	for i := 0; i < 100; i++ {
		q.pop()
	}
	if q.items != nil {
		t.Fatalf("drained queue still holds %d slots", cap(q.items))
	}
}
