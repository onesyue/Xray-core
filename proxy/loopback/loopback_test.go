package loopback

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
)

type testDispatcher struct {
	routing.Dispatcher
	t *testing.T
}

func (d testDispatcher) DispatchLink(ctx context.Context, dest net.Destination, _ *transport.Link) error {
	if session.InboundFromContext(ctx).Tag != "route" || !session.ContentFromContext(ctx).SkipDNSResolve {
		d.t.Error("lost loopback routing settings")
	}
	if dest.Port == 443 {
		return errors.New("dispatch failed")
	}
	return nil
}

func TestDispatchDiagnostics(t *testing.T) {
	var l Loopback
	dispatcher := testDispatcher{t: t}
	if l.init(nil, dispatcher) == nil || l.init(&Config{}, nil) == nil {
		t.Fatal("accepted missing config or dispatcher")
	}
	if err := l.init(&Config{InboundTag: "route"}, dispatcher); err != nil {
		t.Fatal(err)
	}
	inbound := &session.Inbound{Tag: "original"}
	ctx, snapshot := WithDiagnostics(session.ContextWithInbound(t.Context(), inbound))
	_, isolated := WithDiagnostics(ctx)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if !errors.Is(l.Process(canceled, nil, nil), context.Canceled) || l.Process(ctx, nil, nil) == nil {
		t.Fatal("cancellation or missing target ignored")
	}
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			port := net.Port(80)
			if i%2 == 1 {
				port = 443
			}
			ob := &session.Outbound{Target: net.TCPDestination(net.LocalHostIP, port)}
			flow := session.ContextWithOutbounds(ctx, []*session.Outbound{ob})
			if err := l.Process(flow, &transport.Link{}, nil); (err != nil) != (port == 443) || ob.Name != "loopback" {
				t.Errorf("dispatch for %d returned %v, name %q", port, err, ob.Name)
			}
			_ = snapshot()
		})
	}
	wg.Wait()
	want := DiagnosticSnapshot{Dispatched: 8, DispatchErrors: 8, Canceled: 1, Rejected: 1}
	if got := snapshot(); got != want || isolated() != (DiagnosticSnapshot{}) || inbound.Tag != "original" {
		t.Fatalf("got %+v, isolated %+v, upstream tag %q", got, isolated(), inbound.Tag)
	}
}

func TestProcessCanceledBeforeDispatch(t *testing.T) {
	ob := &session.Outbound{Target: net.TCPDestination(net.LocalHostIP, 80)}
	ctx, cancel := context.WithCancel(session.ContextWithOutbounds(t.Context(), []*session.Outbound{ob}))
	cancel()
	err := new(Loopback).Process(ctx, nil, nil)
	if !errors.Is(err, context.Canceled) || ob.Name != "" {
		t.Fatalf("canceled process returned %v, outbound name = %q", err, ob.Name)
	}
	if n := testing.AllocsPerRun(100, func() { _ = new(Loopback).Process(ctx, nil, nil) }); n != 0 {
		t.Fatalf("disabled diagnostics allocated %g times", n)
	}
}

func TestProcessMissingTarget(t *testing.T) {
	for _, test := range []struct {
		name      string
		outbounds []*session.Outbound
	}{
		{"empty", nil},
		{"nil outbound", []*session.Outbound{nil}},
		{"nil address", []*session.Outbound{{Target: net.TCPDestination(nil, 80)}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := session.ContextWithOutbounds(t.Context(), test.outbounds)
			if err := new(Loopback).Process(ctx, nil, nil); err == nil {
				t.Fatal("missing target accepted")
			}
		})
	}
}
