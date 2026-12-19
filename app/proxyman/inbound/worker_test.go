package inbound

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet/stat"
)

func testUDPWorker(t *testing.T) (*udpWorker, connID) {
	t.Helper()
	w := &udpWorker{
		ctx:        t.Context(),
		address:    net.LocalHostIP,
		activeConn: make(map[connID]*udpConn),
	}
	return w, connID{src: net.UDPDestination(net.LocalHostIP, 1234)}
}

func TestUDPWorkerExpiryAndReplacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, id := testUDPWorker(t)
		defer w.Close()
		old, exists := w.getConnection(id)
		if exists || old == nil || old.ctx.Err() != nil {
			t.Fatal("new connection was not initialized")
		}
		if got, reused := w.getConnection(id); !reused || got != old {
			t.Fatal("live session was not reused")
		}
		<-time.After(2 * time.Minute)
		synctest.Wait()
		if old.ctx.Err() != nil {
			t.Fatal("expired at the inclusive idle boundary")
		}
		<-time.After(time.Minute)
		synctest.Wait()
		if old.ctx.Err() != context.Canceled || w.checker != nil || len(w.activeConn) != 0 {
			t.Fatal("idle session or timer was retained")
		}
		next, reused := w.getConnection(id)
		if reused || next == nil || next == old || w.checker == nil {
			t.Fatal("replacement did not restart cleanup")
		}
		w.removeConn(id, old)
		if w.activeConn[id] != next {
			t.Fatal("old cleanup deleted a replacement")
		}
		next.Close()
		w.removeConn(id, next)
		if w.checker != nil {
			t.Fatal("last session left a running timer")
		}
	})
}

func TestUDPWorkerDrainAndShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, id := testUDPWorker(t)
		if w.Start() == nil {
			t.Fatal("missing session mode accepted")
		}
		conn, _ := w.getConnection(id)
		if err := w.StopAccepting(); err != nil || conn.ctx.Err() != nil {
			t.Fatal("listener drain canceled a live session")
		}
		go func() {
			conn.ReadMultiBuffer()
			conn.Close()
			w.removeConn(id, conn)
		}()
		synctest.Wait()
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if conn.ctx.Err() != context.Canceled || w.activeConn != nil || w.checker != nil {
			t.Fatal("shutdown left active UDP work")
		}
		b := buf.New()
		b.WriteByte(1)
		w.callback(b, id.src, net.Destination{})
		if !b.IsEmpty() || w.checker != nil || len(w.activeConn) != 0 {
			t.Fatal("late packet was retained or restarted the worker")
		}
	})
}

type countCloseInbound struct {
	drainEchoInbound
	closes int
}

func (p *countCloseInbound) Close() error { p.closes++; return nil }

func TestWorkersCloseSharedProxyOnce(t *testing.T) {
	p := &countCloseInbound{}
	h := &AlwaysOnInboundHandler{proxy: p, workers: []worker{&udpWorker{proxy: p}, &udpWorker{proxy: p}}}
	if err := h.Close(); err != nil || p.closes != 1 {
		t.Fatal("protocol must be closed once after all workers stop")
	}
}

type earlyConnection struct {
	stat.Connection
	closed bool
}

func (c *earlyConnection) Close() error { c.closed = true; return nil }

func TestTCPWorkerEarlyAcceptOnListenFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := new(tcpWorker)
		ready := make(chan struct{})
		conn := new(earlyConnection)
		go w.accept(ready, conn)
		synctest.Wait()
		if conn.closed {
			t.Error("handled connection before listener publication")
		}
		close(ready)
		synctest.Wait()
		if !conn.closed {
			t.Error("connection survived failed listener startup")
		}
	})
}
