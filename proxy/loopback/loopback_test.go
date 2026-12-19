package loopback

import (
	"context"
	"io"
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
)

type testDispatcher struct {
	routing.Dispatcher
	dispatch func(context.Context) error
}

func (d testDispatcher) DispatchLink(ctx context.Context, _ net.Destination, _ *transport.Link) error {
	return d.dispatch(ctx)
}

func TestLoopbackDiagnostics(t *testing.T) {
	if startSession(t.Context()) != nil {
		t.Fatal("diagnostics enabled by default")
	}
	ctx, d := WithDiagnostics(t.Context())
	child, separate := WithDiagnostics(ctx)
	calls := 0
	l := new(Loopback)
	dispatcher := testDispatcher{dispatch: func(ctx context.Context) error {
		calls++
		if calls == 1 {
			if s, e, c := d.Snapshot(); s != 1 || e != 0 || c != 0 {
				t.Fatalf("in-progress totals = %d %d %d", s, e, c)
			}
			return nil
		}
		return io.ErrClosedPipe
	}}
	if l.init(nil, dispatcher) == nil || l.init(&Config{}, nil) == nil {
		t.Fatal("accepted incomplete configuration")
	}
	if err := l.init(&Config{}, dispatcher); err != nil {
		t.Fatal(err)
	}
	ob := &session.Outbound{Target: net.TCPDestination(net.DomainAddress("test.invalid"), 80)}
	link := new(transport.Link)
	if l.Process(session.ContextWithOutbounds(ctx, []*session.Outbound{ob}), link, nil) != nil {
		t.Fatal("dispatch failed")
	}
	if l.Process(session.ContextWithOutbounds(ctx, []*session.Outbound{ob}), link, nil) == nil {
		t.Fatal("dispatch failure lost")
	}
	for _, outbounds := range [][]*session.Outbound{nil, {nil}, {{}}, {{Target: net.Destination{Network: net.Network_TCP}}}} {
		if l.Process(session.ContextWithOutbounds(child, outbounds), link, nil) == nil {
			t.Fatal("accepted invalid outbound")
		}
	}
	if l.Process(session.ContextWithOutbounds(child, []*session.Outbound{ob}), nil, nil) == nil || calls != 2 {
		t.Fatal("invalid dispatch")
	}
	if s, e, c := d.Snapshot(); s != 2 || e != 1 || c != 2 {
		t.Fatalf("totals = %d %d %d", s, e, c)
	}
	if s, e, c := separate.Snapshot(); s != 5 || e != s || c != s {
		t.Fatalf("child totals = %d %d %d", s, e, c)
	}
}
