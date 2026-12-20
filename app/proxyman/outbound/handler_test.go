package outbound_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/xtls/xray-core/app/policy"
	. "github.com/xtls/xray-core/app/proxyman/outbound"
	"github.com/xtls/xray-core/app/stats"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/session"
	core "github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/proxy/freedom"
	"github.com/xtls/xray-core/transport/internet/stat"
	_ "github.com/xtls/xray-core/transport/internet/tcp"
)

func TestInterfaces(t *testing.T) {
	_ = outbound.Handler(new(Handler))
	_ = outbound.Manager(new(Manager))
}

const xrayKey core.XrayKey = 1

func checkOutboundDial(t *testing.T, ctx context.Context, h *Handler, wantCounter bool) {
	t.Helper()
	server, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.LocalHostIP.IP()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = server.Close() }()
	dest := net.TCPDestination(net.LocalHostIP, net.Port(server.Addr().(*net.TCPAddr).Port))
	conn, err := h.Dial(ctx, dest)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, ok := conn.(*stat.CounterConnection); ok != wantCounter {
		t.Errorf("got %T, want counter %t", conn, wantCounter)
	}
	expired, cancel := context.WithTimeout(ctx, 0)
	defer cancel()
	if conn, err := h.Dial(expired, dest); conn != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expired dial returned %T, %v", conn, err)
	}
	if conn, err := h.Dial(ctx, net.Destination{}); conn != nil || err == nil {
		t.Errorf("failed dial returned %T, %v", conn, err)
	}
}

func TestOutboundWithoutStatCounter(t *testing.T) {
	config := &core.Config{
		App: []*serial.TypedMessage{
			serial.ToTypedMessage(&stats.Config{}),
			serial.ToTypedMessage(&policy.Config{
				System: &policy.SystemPolicy{
					Stats: &policy.SystemPolicy_Stats{
						InboundUplink: true,
					},
				},
			}),
		},
	}

	v, _ := core.New(config)
	v.AddFeature(outbound.Manager(new(Manager)))
	ctx := context.WithValue(context.Background(), xrayKey, v)
	ctx = session.ContextWithOutbounds(ctx, []*session.Outbound{{}})
	h, _ := NewHandler(ctx, &core.OutboundHandlerConfig{
		Tag:           "tag",
		ProxySettings: serial.ToTypedMessage(&freedom.Config{FinalRules: []*freedom.FinalRuleConfig{{Action: freedom.RuleAction_Allow}}}),
	})
	checkOutboundDial(t, ctx, h.(*Handler), false)
}

func TestOutboundWithStatCounter(t *testing.T) {
	config := &core.Config{
		App: []*serial.TypedMessage{
			serial.ToTypedMessage(&stats.Config{}),
			serial.ToTypedMessage(&policy.Config{
				System: &policy.SystemPolicy{
					Stats: &policy.SystemPolicy_Stats{
						OutboundUplink:   true,
						OutboundDownlink: true,
					},
				},
			}),
		},
	}

	v, _ := core.New(config)
	v.AddFeature(outbound.Manager(new(Manager)))
	ctx := context.WithValue(context.Background(), xrayKey, v)
	ctx = session.ContextWithOutbounds(ctx, []*session.Outbound{{}})
	h, _ := NewHandler(ctx, &core.OutboundHandlerConfig{
		Tag:           "tag",
		ProxySettings: serial.ToTypedMessage(&freedom.Config{FinalRules: []*freedom.FinalRuleConfig{{Action: freedom.RuleAction_Allow}}}),
	})
	checkOutboundDial(t, ctx, h.(*Handler), true)
}

func TestTagsCache(t *testing.T) {
	ctx := t.Context()
	m, err := New(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	check := func(selectors []string, want ...string) {
		t.Helper()
		if got := m.Select(selectors); !slices.Equal(got, want) {
			t.Fatal("选择结果不符")
		}
	}
	prefix := []string{"a", "b"}
	check(prefix)
	for _, tag := range []string{"b", "a,b", "a"} {
		if err := m.AddHandler(ctx, &testOutbound{tag: tag}); err != nil {
			t.Fatal(err)
		}
	}
	result := m.Select(prefix)
	if !slices.Equal(result, []string{"a", "a,b", "b"}) {
		t.Fatal("添加后缓存未更新")
	}
	result[0] = "changed"
	check(prefix, "a", "a,b", "b")
	m.Select(prefix)[1] = "changed"
	check(prefix, "a", "a,b", "b")
	check([]string{"a,b"}, "a,b")
	check(nil)
	check([]string{""}, "a", "a,b", "b")
	if err := m.RemoveHandler(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	check(prefix, "a", "a,b")
}

func TestConcurrentTagsCache(t *testing.T) {
	ctx := t.Context()
	m, err := New(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	begin := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(3)
	for range 2 {
		go func() {
			defer wg.Done()
			<-begin
			for range 128 {
				got := m.Select([]string{"node"})
				if len(got) > 1 || len(got) == 1 && got[0] != "node" {
					t.Error("并发选择结果不符")
					return
				}
				if len(got) == 1 {
					got[0] = "changed"
				}
				if m.Snapshot("node").Tagged > 1 {
					t.Error("注册数不符")
				}
			}
		}()
	}
	go func() {
		defer wg.Done()
		<-begin
		for range 128 {
			if err := m.AddHandler(ctx, &testOutbound{tag: "node"}); err != nil {
				t.Error(err)
				return
			}
			if err := m.RemoveHandler(ctx, "node"); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	close(begin)
	wg.Wait()
	if len(m.Select([]string{"node"})) != 0 {
		t.Fatal("移除后仍有缓存")
	}
}
