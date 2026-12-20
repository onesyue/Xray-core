package tcp

import (
	"fmt"
	"io"
	"net"
	"testing"
)

type scriptedListener struct {
	net.Listener
	calls int
}

func (l *scriptedListener) Accept() (net.Conn, error) {
	l.calls++
	switch l.calls {
	case 1:
		return nil, io.ErrClosedPipe
	case 2:
		return nil, fmt.Errorf("监听结束: %w", net.ErrClosed)
	default:
		panic("监听结束后仍在接收连接")
	}
}

func TestKeepAcceptingAfterPeerClose(t *testing.T) {
	raw := new(scriptedListener)
	l := &Listener{listener: raw}
	l.keepAccepting()
	if raw.calls != 2 {
		t.Fatal("单个连接关闭导致监听提前退出")
	}
}

type blockingListener struct {
	net.Listener
	started chan struct{}
	closed  chan struct{}
}

func (l *blockingListener) Accept() (net.Conn, error) {
	close(l.started)
	<-l.closed
	return nil, io.ErrClosedPipe
}

func (l *blockingListener) Close() error {
	close(l.closed)
	return nil
}

func TestCloseStopsBlockedAccept(t *testing.T) {
	raw := &blockingListener{started: make(chan struct{}), closed: make(chan struct{})}
	l := &Listener{listener: raw}
	done := make(chan struct{})
	go func() {
		defer close(done)
		l.keepAccepting()
	}()
	<-raw.started
	if err := l.Close(); err != nil {
		t.Fatal("关闭监听器失败")
	}
	<-done
}
