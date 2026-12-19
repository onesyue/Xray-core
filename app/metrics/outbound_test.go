package metrics

import (
	"io"
	"net"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/signal/done"
)

func TestOutboundListenerClose(t *testing.T) {
	l := &OutboundListener{buffer: make(chan net.Conn, 1), done: done.New()}
	add := func() net.Conn {
		c, peer := net.Pipe()
		t.Cleanup(func() { c.Close(); peer.Close() })
		l.add(c)
		return peer
	}
	checkClosed := func(peer net.Conn) {
		t.Helper()
		if len(l.buffer) != 0 {
			t.Fatal("connection queued after close")
		}
		if _, err := peer.Read(make([]byte, 1)); err != io.EOF {
			t.Fatal("peer still open")
		}
	}
	queued := add()
	full := add()
	if len(l.buffer) != 1 {
		t.Fatal("expected one queued connection")
	}
	l.Close()
	checkClosed(queued)
	checkClosed(full)
	for range 32 {
		checkClosed(add())
	}
	if c, err := l.Accept(); c != nil || err == nil {
		t.Fatal("accepted after close")
	}
}

func TestConcurrentListenerClose(t *testing.T) {
	for range 32 {
		l := &OutboundListener{buffer: make(chan net.Conn, 1), done: done.New()}
		c, peer := net.Pipe()
		var wg sync.WaitGroup
		wg.Go(func() { l.add(c) })
		wg.Go(func() { l.Close() })
		wg.Wait()
		peer.Close()
		if len(l.buffer) != 0 {
			t.Fatal("connection stranded during close")
		}
	}
}
