package wireguard

import (
	"context"
	"io"
	"net"
	"net/netip"
	"os"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/buf"
	xtun "github.com/xtls/xray-core/proxy/tun"
	"golang.org/x/net/dns/dnsmessage"
	"golang.zx2c4.com/wireguard/tun"
)

type testStack struct {
	xtun.Stack
	inputs int
}

func (*testStack) Close() error   { return nil }
func (s *testStack) Input([]byte) { s.inputs++ }

func testDevice() *netTun {
	return &netTun{
		stack:   &testStack{},
		packets: make(chan *buf.Buffer, 1),
		closed:  make(chan struct{}),
		events:  make(chan tun.Event),
	}
}

func TestNetTunCloseWithWriteInFlightDoesNotPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dev := testDevice()
		queued := buf.New()
		dev.packets <- queued
		done := make(chan error, 1)
		go func() { done <- dev.WritePacket(nil, []byte("blocked")) }()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("write did not block on full queue")
		default:
		}
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() { dev.Close() })
		}
		wg.Wait()
		if <-done != os.ErrClosed || queued.Cap() != 0 || len(dev.packets) != 0 {
			t.Fatal("blocked writer or queued buffer survived close")
		}
		if dev.WritePacket(nil, []byte{1}) != os.ErrClosed {
			t.Fatal("packet accepted after close")
		}
		if _, err := dev.Write([][]byte{{1}}, 0); err != os.ErrClosed {
			t.Fatal("write accepted after close")
		}
		if _, err := dev.Read([][]byte{{0}}, []int{0}, 0); err != os.ErrClosed {
			t.Fatal("read succeeded after close")
		}
	})
}

func TestNetTunBufferBounds(t *testing.T) {
	if _, _, err := CreateNetTUN(nil, nil, -1, nil); err != os.ErrInvalid {
		t.Fatal("accepted negative MTU")
	}
	if strconv.IntSize == 64 {
		oversized := int64(1) << 32
		if _, _, err := CreateNetTUN(nil, nil, int(oversized), nil); err != os.ErrInvalid {
			t.Fatal("truncated oversized MTU")
		}
	}
	dev := testDevice()
	defer dev.Close()
	if err := dev.WritePacket([]byte{1}, []byte{2}); err != nil {
		t.Fatal(err)
	}
	dst, sizes := [][]byte{{0, 0}}, []int{0}
	for _, offset := range []int{-1, 3} {
		if _, err := dev.Read(dst, sizes, offset); err != os.ErrInvalid {
			t.Fatal("accepted invalid read offset")
		}
		if _, err := dev.Write(dst, offset); err != os.ErrInvalid {
			t.Fatal("accepted invalid write offset")
		}
	}
	if _, err := dev.Read(nil, sizes, 0); err != os.ErrInvalid {
		t.Fatal("accepted missing packet buffer")
	}
	if _, err := dev.Read(dst, nil, 0); err != os.ErrInvalid {
		t.Fatal("accepted missing size buffer")
	}
	if n, err := dev.Read(dst, sizes, 1); n != 0 || err != io.ErrShortBuffer || dst[0][1] != 0 {
		t.Fatal("truncated packet")
	}
	if err := dev.WritePacket([]byte{1}, []byte{2}); err != nil {
		t.Fatal(err)
	}
	if n, err := dev.Read(dst, sizes, 0); n != 1 || err != nil || sizes[0] != 2 || dst[0][1] != 2 {
		t.Fatal("exact fit failed")
	}
	if n, err := dev.Write([][]byte{{0, 1}, nil}, 1); n != 1 || err != os.ErrInvalid || dev.stack.(*testStack).inputs != 1 {
		t.Fatal("incorrect partial batch result")
	}
}

type deadlineConn struct {
	net.Conn
	closed int
}

func (*deadlineConn) SetDeadline(time.Time) error { return io.ErrClosedPipe }
func (c *deadlineConn) Close() error              { c.closed++; return nil }

func TestExchangeClosesOnDeadlineError(t *testing.T) {
	conn := new(deadlineConn)
	tnet := &Net{DialUDPAddrPort: func(netip.AddrPort, netip.AddrPort) (net.Conn, error) { return conn, nil }}
	q := dnsmessage.Question{Name: dnsmessage.MustNewName("test.invalid."), Type: dnsmessage.TypeA, Class: dnsmessage.ClassINET}
	_, _, err := tnet.exchange(context.Background(), netip.Addr{}, q, time.Minute)
	if err != io.ErrClosedPipe || conn.closed != 1 {
		t.Fatal("deadline failure did not close the connection exactly once")
	}
}
