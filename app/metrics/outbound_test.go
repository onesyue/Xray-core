package metrics

import (
	"context"
	"net"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/xtls/xray-core/common/signal/done"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/pipe"
)

func testListener() *OutboundListener {
	return &OutboundListener{buffer: make(chan net.Conn, 1), done: done.New()}
}

type watchedConn struct {
	net.Conn
	closed bool
}

func (c *watchedConn) Close() error {
	c.closed = true
	return nil
}

func TestListenerRejectsFullOrClosed(t *testing.T) {
	l := testListener()
	first, extra := new(watchedConn), new(watchedConn)
	l.add(first)
	l.add(extra)
	if first.closed || !extra.closed {
		t.Fatal("wrong connection rejected")
	}
	_ = l.Close()
	late := new(watchedConn)
	l.add(late)
	if !first.closed || !late.closed || len(l.buffer) != 0 {
		t.Fatal("closed listener retained connections")
	}
	if c, err := l.Accept(); c != nil || err == nil {
		t.Fatal("closed listener accepted connection")
	}
}

func TestDispatchStops(t *testing.T) {
	for _, reason := range []string{"cancel", "close", "peer", "already-cancelled"} {
		t.Run(reason, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := testListener()
				o := &Outbound{listener: l}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				defer l.Close()
				if reason == "already-cancelled" {
					cancel()
				}
				r, w := pipe.New()
				returned := make(chan struct{})
				go func() {
					o.Dispatch(ctx, &transport.Link{Reader: r, Writer: w})
					close(returned)
				}()
				synctest.Wait()
				if reason != "already-cancelled" {
					conn, err := l.Accept()
					if err != nil {
						t.Fatal(err)
					}
					defer conn.Close()
					switch reason {
					case "cancel":
						cancel()
					case "close":
						_ = l.Close()
					case "peer":
						_ = conn.Close()
					}
					synctest.Wait()
				}
				select {
				case <-returned:
				default:
					t.Fatal("dispatch remained blocked")
				}
				if len(l.buffer) != 0 {
					t.Fatal("cancelled connection queued")
				}
			})
		})
	}
}

func TestMetricsCloseActiveConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := testListener()
		server := &http.Server{Handler: http.NotFoundHandler()}
		p := &MetricsHandler{handler: &Outbound{listener: l}, server: server}
		go p.serve(l, server)
		a, b := net.Pipe()
		defer b.Close()
		l.add(a)
		synctest.Wait()
		var wg sync.WaitGroup
		for range 2 {
			wg.Go(func() {
				if p.Close() != nil {
					t.Error("close failed")
				}
			})
		}
		wg.Wait()
		synctest.Wait()
		if _, err := b.Write([]byte("x")); err == nil {
			t.Fatal("accepted connection remained open")
		}
	})
}
