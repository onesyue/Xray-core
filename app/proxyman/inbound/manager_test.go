package inbound

import (
	"errors"
	"sync"
	"testing"

	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/core"
	feature "github.com/xtls/xray-core/features/inbound"
)

type failedInbound struct{ drainTestHandler }

func (*failedInbound) Start() error { return errors.New("启动失败") }

func TestInboundSnapshot(t *testing.T) {
	ctx := t.Context()
	m, err := New(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := m.Snapshot(""); got != (proxyman.HandlerSnapshot{Tag: proxyman.MissingTag, State: proxyman.Pending}) {
		t.Fatal("初始状态不符")
	}
	for _, h := range []feature.Handler{nil, (*drainTestHandler)(nil)} {
		if m.AddHandler(ctx, h) == nil {
			t.Fatal("接受了空处理器")
		}
	}
	h := &drainTestHandler{tag: "a"}
	if err := m.AddHandler(ctx, h); err != nil {
		t.Fatal(err)
	}
	if err := m.AddHandler(ctx, &drainTestHandler{}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := m.Start(); err != nil {
			t.Fatal(err)
		}
	}
	if got := m.Snapshot("a"); got != (proxyman.HandlerSnapshot{Tag: proxyman.Duplicate, State: proxyman.Running, Tagged: 1, Untagged: 1}) {
		t.Fatal("注册状态不符")
	}
	if err := m.StopAccepting(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if got := m.Snapshot("a"); got != (proxyman.HandlerSnapshot{Tag: proxyman.Retired, State: proxyman.Running, Retired: 1, Untagged: 1}) {
		t.Fatal("排空状态不符")
	}
	if m.AddHandler(ctx, &drainTestHandler{tag: "a"}) == nil || h.closed.Load() != 0 {
		t.Fatal("排空标签被复用")
	}
	if err := m.RemoveHandler(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if m.Snapshot("a").Tag != proxyman.Available {
		t.Fatal("标签未释放")
	}
	for range 2 {
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if h.started.Load() != 1 || h.closed.Load() != 1 || m.Snapshot("").State != proxyman.Closed {
		t.Fatal("关闭状态不符")
	}
	if m.AddHandler(ctx, new(drainTestHandler)) == nil {
		t.Fatal("关闭后仍能注册")
	}
}

func TestInboundStartRollback(t *testing.T) {
	ctx := t.Context()
	m, err := New(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Start(); err != nil {
		t.Fatal(err)
	}
	for _, tag := range []string{"a", ""} {
		h := new(failedInbound)
		h.tag = tag
		if m.AddHandler(ctx, h) == nil || h.closed.Load() != 1 || len(m.ListHandlers(ctx)) != 0 {
			t.Fatal("动态注册失败未清理")
		}
	}
	first, failed := new(drainTestHandler), new(failedInbound)
	m, err = New(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range []feature.Handler{first, failed} {
		if err := m.AddHandler(ctx, h); err != nil {
			t.Fatal(err)
		}
	}
	if m.Start() == nil || m.Snapshot("").State != proxyman.Failed {
		t.Fatal("启动失败状态不符")
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if first.closed.Load() != 1 || failed.closed.Load() != 1 {
		t.Fatal("批量启动回滚不完整")
	}
}

func TestInboundConcurrentRegistration(t *testing.T) {
	ctx := t.Context()
	m, err := New(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Start(); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	begin := make(chan struct{})
	candidates := make([]*drainTestHandler, 8)
	for i := range candidates {
		h := &drainTestHandler{tag: "a"}
		candidates[i] = h
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-begin
			_ = m.AddHandler(ctx, h)
			if m.Snapshot("a").Tagged != 1 {
				t.Error("注册数不符")
			}
		}()
	}
	close(begin)
	wg.Wait()
	wg.Add(2)
	go func() { defer wg.Done(); _ = m.StopAccepting(ctx, "a") }()
	go func() {
		defer wg.Done()
		if err := m.RemoveHandler(ctx, "a"); err != nil {
			t.Error(err)
		}
	}()
	wg.Wait()
	var started, closed int32
	for _, h := range candidates {
		started += h.started.Load()
		closed += h.closed.Load()
	}
	if started != 1 || closed != 1 || m.Snapshot("a").Tag != proxyman.Available {
		t.Fatal("并发注册或移除不完整")
	}
}

func TestInboundMissingConfig(t *testing.T) {
	for _, cfg := range []*core.InboundHandlerConfig{nil, {}, {ReceiverSettings: &serial.TypedMessage{}}} {
		if _, err := NewHandler(t.Context(), cfg); err == nil {
			t.Fatal("接受了不完整的配置")
		}
	}
}
