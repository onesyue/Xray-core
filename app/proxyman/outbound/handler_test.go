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
)

func TestInterfaces(t *testing.T) {
	_ = outbound.Handler(new(Handler))
	_ = outbound.Manager(new(Manager))
}

const xrayKey core.XrayKey = 1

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
	conn, _ := h.(*Handler).Dial(ctx, net.TCPDestination(net.DomainAddress("localhost"), 13146))
	_, ok := conn.(*stat.CounterConnection)
	if ok {
		t.Errorf("Expected conn to not be CounterConnection")
	}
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
	conn, _ := h.(*Handler).Dial(ctx, net.TCPDestination(net.DomainAddress("localhost"), 13146))
	_, ok := conn.(*stat.CounterConnection)
	if !ok {
		t.Errorf("Expected conn to be CounterConnection")
	}
}

type managedHandler struct {
	outbound.Handler
	tag      string
	startErr error
	onClose  func()
	closed   int
}

func (h *managedHandler) Tag() string  { return h.tag }
func (h *managedHandler) Start() error { return h.startErr }
func (h *managedHandler) Close() error {
	h.closed++
	if h.onClose != nil {
		h.onClose()
	}
	return nil
}

func TestTagsCache(t *testing.T) {
	ctx := context.Background()
	m, err := New(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tag := range []string{"b", "a,b", "a"} {
		if err := m.AddHandler(ctx, &managedHandler{tag: tag}); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{"a", "a,b", "b"}
	for range 3 {
		got := m.Select([]string{"a", "b"})
		if !slices.Equal(got, want) {
			t.Fatal("selector result was corrupted")
		}
		got[0] = "modified"
	}
	if !slices.Equal(m.Select([]string{"a,b"}), []string{"a,b"}) ||
		len(m.Select(nil)) != 0 || !slices.Equal(m.Select([]string{""}), want) {
		t.Fatal("different selectors shared a cache entry")
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range 100 {
				got := m.Select([]string{""})
				if !slices.Equal(got, want) && !slices.Equal(got, []string{"a", "a,b", "b", "c"}) {
					t.Error("unexpected tag set during update")
					return
				}
				got[0] = "modified"
			}
		}()
	}
	close(start)
	defer wg.Wait()
	for range 100 {
		if err := m.AddHandler(ctx, &managedHandler{tag: "c"}); err != nil {
			t.Fatal(err)
		}
		if len(m.Select([]string{""})) != 4 {
			t.Fatal("stale cache after addition")
		}
		if err := m.RemoveHandler(ctx, "c"); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(m.Select([]string{""}), want) {
			t.Fatal("stale cache after removal")
		}
	}
}

func TestDynamicOutboundLifecycle(t *testing.T) {
	ctx := context.Background()
	m, err := New(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Start(); err != nil {
		t.Fatal(err)
	}
	if m.AddHandler(ctx, nil) == nil {
		t.Fatal("accepted a nil handler")
	}
	startErr := errors.New("start failed")
	for _, tag := range []string{"", "first"} {
		h := &managedHandler{tag: tag, startErr: startErr}
		if m.AddHandler(ctx, h) != startErr || h.closed != 1 || len(m.ListHandlers(ctx)) != 0 || m.GetDefaultHandler() != nil {
			t.Fatal("failed start leaked state")
		}
	}
	first := &managedHandler{tag: "first", onClose: func() {
		if m.GetHandler("first") != nil || m.GetDefaultHandler() != nil {
			t.Error("removed handler still published while closing")
		}
	}}
	second := &managedHandler{tag: "second"}
	for _, h := range []*managedHandler{first, second} {
		if err := m.AddHandler(ctx, h); err != nil {
			t.Fatal(err)
		}
	}
	if m.GetDefaultHandler() != first {
		t.Fatal("unexpected default")
	}
	for range 2 {
		if err := m.RemoveHandler(ctx, first.tag); err != nil {
			t.Fatal(err)
		}
	}
	if first.closed != 1 || m.AddHandler(ctx, &managedHandler{tag: second.tag}) == nil || m.GetDefaultHandler() != nil || m.GetHandler(second.tag) != second {
		t.Fatal("duplicate tag changed routing state")
	}
}

func TestOutboundCloseDetachesBeforeCallbacks(t *testing.T) {
	m, err := New(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	h := &managedHandler{tag: "closing", onClose: func() {
		if m.GetDefaultHandler() != nil || len(m.ListHandlers(t.Context())) != 0 || len(m.Select([]string{""})) != 0 {
			t.Error("handler visible during final close")
		}
	}}
	if err := m.AddHandler(t.Context(), h); err != nil {
		t.Fatal(err)
	}
	if len(m.Select([]string{""})) != 1 {
		t.Fatal("handler missing")
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if err := m.RemoveHandler(t.Context(), h.tag); err != nil || h.closed != 1 {
		t.Fatal("detached handler closed twice")
	}
}
