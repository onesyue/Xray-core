package dns

import (
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/xtls/xray-core/transport/internet/stat"
)

type countedConn struct {
	net.Conn
	closes atomic.Int32
}

func (c *countedConn) Close() error {
	c.closes.Add(1)
	return c.Conn.Close()
}

func TestOutboundRejectsMissingConnection(t *testing.T) {
	for _, conn := range []stat.Connection{nil, (*stat.CounterConnection)(nil), &stat.CounterConnection{}} {
		c := &outboundConn{
			connReady: make(chan struct{}),
			dialer:    func() (stat.Connection, error) { return conn, nil },
		}
		if _, err := c.Write([]byte{1}); err == nil {
			t.Fatal("write accepted missing connection")
		}
		_ = c.Close()
		if _, err := c.Read(nil); err != io.EOF {
			t.Fatalf("read after close returned %v", err)
		}
	}
}

func TestOutboundConcurrentClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &outboundConn{connReady: make(chan struct{})}
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				if _, err := c.Read(make([]byte, 1)); err != io.EOF {
					t.Errorf("read before dial: %v, want EOF", err)
				}
			})
		}
		synctest.Wait()
		for range 8 {
			wg.Go(func() { c.Close() })
		}
		wg.Wait()
		if _, err := c.Write([]byte{1}); err == nil {
			t.Fatal("write after close succeeded")
		}
	})
}

func TestOutboundCloseDuringDial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		local, peer := net.Pipe()
		defer peer.Close()
		conn := &countedConn{Conn: local}
		resume := make(chan struct{})
		c := &outboundConn{
			connReady: make(chan struct{}),
			dialer: func() (stat.Connection, error) {
				<-resume
				return conn, nil
			},
		}
		go func() {
			if _, err := c.Write([]byte{1}); err == nil {
				t.Error("write succeeded after close")
			}
		}()
		synctest.Wait()
		c.Close()
		close(resume)
		synctest.Wait()
		if got := conn.closes.Load(); got != 1 {
			t.Fatalf("underlying closes = %d, want 1", got)
		}
	})
}

func TestOutboundDialWakesAllReaders(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		local, peer := net.Pipe()
		defer peer.Close()
		conn := &countedConn{Conn: local}
		c := &outboundConn{
			connReady: make(chan struct{}),
			dialer:    func() (stat.Connection, error) { return conn, nil },
		}
		var wg sync.WaitGroup
		for range 2 {
			wg.Go(func() {
				var b [1]byte
				if _, err := c.Read(b[:]); err != nil || b[0] != 2 {
					t.Errorf("read = %v, %v", b, err)
				}
			})
		}
		synctest.Wait()
		go func() {
			if _, err := c.Write([]byte{1}); err != nil {
				t.Error(err)
			}
		}()
		var b [1]byte
		if _, err := peer.Read(b[:]); err != nil || b[0] != 1 {
			t.Fatalf("request = %v, %v", b, err)
		}
		if _, err := peer.Write([]byte{2, 2}); err != nil {
			t.Fatal(err)
		}
		wg.Wait()
		for range 4 {
			wg.Go(func() { c.Close() })
		}
		wg.Wait()
		if got := conn.closes.Load(); got != 1 {
			t.Fatalf("underlying closes = %d, want 1", got)
		}
	})
}
