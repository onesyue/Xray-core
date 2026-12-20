package inbound

import (
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/net"
)

type countedInbound struct {
	drainEchoInbound
	closes int
}

func (p *countedInbound) Close() error { p.closes++; return nil }

func TestInboundSharedProxyCleanup(t *testing.T) {
	p := new(countedInbound)
	first := &udpWorker{proxy: p, ctx: t.Context(), address: net.AnyIP, activeConn: make(map[connID]*udpConn)}
	second := &udpWorker{proxy: p}
	h := &AlwaysOnInboundHandler{proxy: p, workers: []worker{first, second, &tcpWorker{proxy: p}, &dsWorker{proxy: p}}}
	id := connID{src: net.UDPDestination(net.AnyIP, 1)}
	conn, existing := first.getConnection(id)
	if existing || conn == nil {
		t.Fatal("未创建连接")
	}
	if err := h.StopAccepting(); err != nil {
		t.Fatal(err)
	}
	if p.closes != 0 || conn.ctx.Err() != nil {
		t.Fatal("排空提前关闭了会话")
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	if p.closes != 1 || conn.ctx.Err() == nil || !conn.done.Done() {
		t.Fatal("共享代理或连接未正确清理")
	}
	if late, _ := first.getConnection(id); late != nil {
		t.Fatal("关闭后仍能新建会话")
	}
}

func TestUDPReplacementSurvivesOldCleanup(t *testing.T) {
	w := &udpWorker{ctx: t.Context(), address: net.AnyIP, activeConn: make(map[connID]*udpConn)}
	id := connID{src: net.UDPDestination(net.AnyIP, 1)}
	old, _ := w.getConnection(id)
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	current, existing := w.getConnection(id)
	if existing || current == old {
		t.Fatal("复用了已关闭会话")
	}
	w.removeConn(id, old)
	if got, found := w.getConnection(id); !found || got != current {
		t.Fatal("旧会话清理误删了新会话")
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); current.Close(); w.removeConn(id, current) }()
	go func() {
		defer wg.Done()
		if err := w.closeWorker(); err != nil {
			t.Error(err)
		}
	}()
	wg.Wait()
	if !current.done.Done() || len(w.activeConn) != 0 {
		t.Fatal("并发清理不完整")
	}
}

func TestMissingAlwaysOnConfig(t *testing.T) {
	if _, err := NewAlwaysOnInboundHandler(t.Context(), "", nil, nil); err == nil {
		t.Fatal("接受了空接收设置")
	}
}
