package outbound_test

import (
	"errors"
	"testing"

	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/app/proxyman/outbound"
	"github.com/xtls/xray-core/core"
	feature "github.com/xtls/xray-core/features/outbound"
)

type testOutbound struct {
	feature.Handler
	tag            string
	fail           bool
	starts, closes int
}

func (h *testOutbound) Tag() string { return h.tag }
func (h *testOutbound) Start() error {
	h.starts++
	if h.fail {
		return errors.New("启动失败")
	}
	return nil
}
func (h *testOutbound) Close() error { h.closes++; return nil }

func TestOutboundSnapshotAndOwnership(t *testing.T) {
	ctx := t.Context()
	m, err := outbound.New(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := m.Snapshot(""); got != (proxyman.HandlerSnapshot{State: proxyman.Pending, Tag: proxyman.MissingTag}) {
		t.Fatal("初始状态不符")
	}
	for _, h := range []feature.Handler{nil, (*testOutbound)(nil)} {
		if m.AddHandler(ctx, h) == nil {
			t.Fatal("接受了空处理器")
		}
	}
	if err := m.Start(); err != nil {
		t.Fatal(err)
	}
	for _, tag := range []string{"x", ""} {
		h := &testOutbound{tag: tag, fail: true}
		if m.AddHandler(ctx, h) == nil || h.closes != 1 || m.GetDefaultHandler() != nil || len(m.ListHandlers(ctx)) != 0 {
			t.Fatal("启动失败后残留处理器")
		}
	}
	a, b := &testOutbound{tag: "a"}, &testOutbound{tag: "b"}
	for _, h := range []*testOutbound{a, b} {
		if err := m.AddHandler(ctx, h); err != nil {
			t.Fatal(err)
		}
	}
	if m.GetDefaultHandler() != a {
		t.Fatal("默认出站不符")
	}
	if err := m.RemoveHandler(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	rejected := &testOutbound{tag: "b"}
	if m.AddHandler(ctx, rejected) == nil || m.GetDefaultHandler() != nil || rejected.starts != 0 || rejected.closes != 0 {
		t.Fatal("重复标签改变了默认出站或处理器所有权")
	}
	if got := m.Snapshot("b"); got != (proxyman.HandlerSnapshot{State: proxyman.Running, Tagged: 1, Tag: proxyman.Duplicate}) {
		t.Fatal("重复标签状态不符")
	}
	if m.Snapshot("a").Tag != proxyman.Available || m.GetHandler("b") != b {
		t.Fatal("快照影响了注册")
	}
	unnamed := new(testOutbound)
	if err := m.AddHandler(ctx, unnamed); err != nil {
		t.Fatal(err)
	}
	if m.Snapshot("").Untagged != 1 || m.GetDefaultHandler() != unnamed {
		t.Fatal("无标签出站状态不符")
	}
	if err := m.Start(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if m.Snapshot("").State != proxyman.Closed || a.closes != 1 || b.closes != 1 || b.starts != 1 || unnamed.closes != 1 {
		t.Fatal("处理器生命周期不符")
	}
	if m.AddHandler(ctx, &testOutbound{tag: "late"}) == nil {
		t.Fatal("关闭后仍能注册")
	}
}

func TestOutboundStartRollback(t *testing.T) {
	ctx := t.Context()
	m, err := outbound.New(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	first, failed := new(testOutbound), &testOutbound{fail: true}
	for _, h := range []*testOutbound{first, failed} {
		if err := m.AddHandler(ctx, h); err != nil {
			t.Fatal(err)
		}
	}
	if m.Start() == nil || m.Snapshot("").State != proxyman.Failed {
		t.Fatal("启动失败未体现")
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if first.closes != 1 || failed.closes != 1 {
		t.Fatal("批量启动回滚不完整")
	}
}

func TestOutboundMissingConfig(t *testing.T) {
	for _, cfg := range []*core.OutboundHandlerConfig{nil, {}} {
		if _, err := outbound.NewHandler(t.Context(), cfg); err == nil {
			t.Fatal("接受了不完整的配置")
		}
	}
}

func TestRemoveHandlerIfCurrent(t *testing.T) {
	ctx := t.Context()
	m, err := outbound.New(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if m.RemoveHandlerIfCurrent(ctx, (*testOutbound)(nil)) == nil {
		t.Fatal("未拒绝空处理器")
	}
	current, old := &testOutbound{tag: "a"}, &testOutbound{tag: "a"}
	if err := m.AddHandler(ctx, current); err != nil {
		t.Fatal(err)
	}
	if err := m.RemoveHandlerIfCurrent(ctx, old); err != nil {
		t.Fatal(err)
	}
	if m.GetDefaultHandler() != current || m.GetHandler("a") != current || current.closes != 0 {
		t.Fatal("误删其他实例")
	}
	if err := m.RemoveHandlerIfCurrent(ctx, current); err != nil {
		t.Fatal(err)
	}
	if m.GetDefaultHandler() != nil || m.GetHandler("a") != nil || current.closes != 1 {
		t.Fatal("未清理当前实例")
	}
}
