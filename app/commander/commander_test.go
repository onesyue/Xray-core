package commander

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/xtls/xray-core/app/proxyman"
	manager "github.com/xtls/xray-core/app/proxyman/outbound"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/signal/done"
	"github.com/xtls/xray-core/features/outbound"
)

func TestCommanderRegistration(t *testing.T) {
	for _, tc := range []struct {
		name, tag      string
		before, during proxyman.Registration
	}{
		{"tagged", "control", proxyman.Available, proxyman.Registered},
		{"untagged", "", proxyman.MissingTag, proxyman.MissingTag},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, err := manager.New(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Start(); err != nil {
				t.Fatal(err)
			}
			c := &Commander{ohm: m, tag: tc.tag}
			t.Cleanup(func() { c.Close() })
			if got := c.Snapshot(); got != (ServerSnapshot{State: proxyman.Pending, Tag: tc.before}) {
				t.Fatal("启动前状态不符")
			}
			for range 2 {
				if err := c.Start(); err != nil {
					t.Fatal(err)
				}
				original := m.GetDefaultHandler()
				if err := c.Start(); err != nil {
					t.Fatal(err)
				}
				if original == nil || original != m.GetDefaultHandler() || len(m.ListHandlers(t.Context())) != 1 {
					t.Fatal("重复启动改变了注册")
				}
				if got := c.Snapshot(); got != (ServerSnapshot{State: proxyman.Running, Tag: tc.during, Registered: true}) {
					t.Fatal("启动后状态不符")
				}
				for range 2 {
					if err := c.Close(); err != nil {
						t.Fatal(err)
					}
				}
				if got := c.Snapshot(); got != (ServerSnapshot{State: proxyman.Closed, Tag: tc.before}) || len(m.ListHandlers(t.Context())) != 0 || m.GetDefaultHandler() != nil {
					t.Fatal("关闭后仍有注册")
				}
			}
		})
	}
}

func TestCommanderClosePreservesReplacement(t *testing.T) {
	ctx := t.Context()
	m, err := manager.New(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	c := &Commander{ohm: m, tag: "control"}
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if err := m.RemoveHandler(ctx, c.tag); err != nil {
		t.Fatal(err)
	}
	next := &Outbound{tag: c.tag, listener: &OutboundListener{done: done.New()}}
	if err := m.AddHandler(ctx, next); err != nil {
		t.Fatal(err)
	}
	if got := c.Snapshot(); got.Registered || got.Tag != proxyman.Duplicate {
		t.Fatal("未识别同名替换项")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if m.GetHandler(c.tag) != next || next.listener.done.Done() {
		t.Fatal("关闭误删同名替换项")
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
}

type rejectManager struct {
	outbound.Manager
	captured *Outbound
}

func (m *rejectManager) AddHandler(_ context.Context, h outbound.Handler) error {
	m.captured = h.(*Outbound)
	return errors.New("拒绝注册")
}

func TestCommanderFailedRegistration(t *testing.T) {
	m, err := manager.New(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	bad := &rejectManager{Manager: m}
	c := &Commander{ohm: bad, tag: "control"}
	if c.Start() == nil || c.server != nil || c.handler != nil || c.Snapshot().State != proxyman.Failed {
		t.Fatal("注册失败仍在运行")
	}
	if bad.captured == nil || !bad.captured.listener.done.Done() {
		t.Fatal("注册失败未关闭监听器")
	}
	c.ohm = m
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCommanderMissingInputs(t *testing.T) {
	for _, cfg := range []*Config{nil, {Service: []*serial.TypedMessage{nil}}} {
		if _, err := NewCommander(t.Context(), cfg); err == nil {
			t.Fatal("接受了空服务配置")
		}
	}
	c := &Commander{tag: "control"}
	if c.Snapshot().Tag != proxyman.Unknown || c.Start() == nil {
		t.Fatal("缺少管理器仍能启动")
	}
	direct := &Commander{listen: "invalid"}
	if direct.Snapshot().Tag != proxyman.NotRequired || direct.Start() == nil || direct.server != nil || direct.Snapshot().State != proxyman.Failed {
		t.Fatal("直接监听失败状态不符")
	}
}

func TestCommanderConcurrentLifecycle(t *testing.T) {
	m, err := manager.New(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	c := &Commander{ohm: m, tag: "control"}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range 8 {
				if err := c.Start(); err != nil {
					t.Error(err)
					return
				}
				s := c.Snapshot()
				if s.State == proxyman.Running && !s.Registered || s.State == proxyman.Closed && s.Registered {
					t.Error("并发快照状态不一致")
				}
				if err := c.Close(); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	if len(m.ListHandlers(t.Context())) != 0 {
		t.Fatal("并发关闭残留注册")
	}
}

type countedConn struct {
	net.Conn
	closes atomic.Int32
}

func (c *countedConn) Close() error { c.closes.Add(1); return nil }

func TestListenerDrainAndReject(t *testing.T) {
	l := &OutboundListener{done: done.New(), buffer: make(chan net.Conn, 1)}
	accepted, queued, overflow := new(countedConn), new(countedConn), new(countedConn)
	l.add(accepted)
	if conn, err := l.Accept(); err != nil || conn != accepted {
		t.Fatal("未交付已接受连接")
	}
	l.add(queued)
	l.add(overflow)
	if overflow.closes.Load() != 1 || queued.closes.Load() != 0 {
		t.Fatal("缓冲区满时处理错误")
	}
	for range 2 {
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if accepted.closes.Load() != 0 || queued.closes.Load() != 1 {
		t.Fatal("关闭时连接所有权不符")
	}
	accepted.Close()
	for range 16 {
		late := new(countedConn)
		l.add(late)
		if late.closes.Load() != 1 || len(l.buffer) != 0 {
			t.Fatal("关闭后仍有连接入队")
		}
	}
	if _, err := l.Accept(); err == nil {
		t.Fatal("关闭后仍能接受连接")
	}
}

type callbackOutbound struct {
	outbound.Handler
	onClose func()
}

func (*callbackOutbound) Tag() string    { return "control" }
func (h *callbackOutbound) Close() error { h.onClose(); return nil }

func TestCommanderSnapshotInCloseCallback(t *testing.T) {
	m, err := manager.New(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	c := &Commander{ohm: m, tag: "control"}
	var got ServerSnapshot
	old := &callbackOutbound{onClose: func() { got = c.Snapshot() }}
	if err := m.AddHandler(t.Context(), old); err != nil {
		t.Fatal(err)
	}
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if got.State != proxyman.Starting || got.Tag != proxyman.Available {
		t.Fatal("回调未观察到替换中的状态")
	}
}

func TestDirectRebind(t *testing.T) {
	c := &Commander{listen: t.TempDir() + "/s"}
	for range 2 {
		if err := c.Start(); err != nil {
			t.Fatal("未能绑定临时监听器")
		}
		if got := c.Snapshot(); got.State != proxyman.Running || got.Tag != proxyman.NotRequired || got.Registered {
			t.Fatal("直接监听状态不符")
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
