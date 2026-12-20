package loopback

import (
	"context"
	"errors"
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
)

func TestProcessCanceledBeforeDispatch(t *testing.T) {
	ob := &session.Outbound{Target: net.TCPDestination(net.LocalHostIP, 80)}
	ctx, cancel := context.WithCancel(session.ContextWithOutbounds(t.Context(), []*session.Outbound{ob}))
	cancel()
	err := new(Loopback).Process(ctx, nil, nil)
	if !errors.Is(err, context.Canceled) || ob.Name != "" {
		t.Fatalf("canceled process returned %v, outbound name = %q", err, ob.Name)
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
		{"empty domain", []*session.Outbound{{Target: net.UDPDestination(net.DomainAddress(""), 53)}}},
		{"zero port", []*session.Outbound{{Target: net.TCPDestination(net.LocalHostIP, 0)}}},
		{"invalid network", []*session.Outbound{{Target: net.Destination{Network: 99, Address: net.LocalHostIP, Port: 80}}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := session.ContextWithOutbounds(t.Context(), test.outbounds)
			l := &Loopback{dispatcherInstance: &dispatchStub{}}
			if err := l.Process(ctx, &transport.Link{}, nil); err == nil {
				t.Fatal("missing target accepted")
			}
		})
	}
}

type dispatchStub struct {
	routing.Dispatcher
	err error
}

func (d *dispatchStub) DispatchLink(context.Context, net.Destination, *transport.Link) error {
	return d.err
}

func TestLoopbackDispatchGuards(t *testing.T) {
	ob := &session.Outbound{Target: net.UnixDestination(net.DomainAddress("/tmp/test.sock"))}
	ctx := session.ContextWithOutbounds(t.Context(), []*session.Outbound{ob})
	l := new(Loopback)
	if err := l.Process(ctx, &transport.Link{}, nil); err == nil || ob.Name != "" {
		t.Fatalf("missing dispatcher returned %v, outbound name = %q", err, ob.Name)
	}
	l.dispatcherInstance = &dispatchStub{}
	if err := l.Process(ctx, nil, nil); err == nil || ob.Name != "" {
		t.Fatalf("missing link returned %v, outbound name = %q", err, ob.Name)
	}
	ctx, cancel := context.WithCancel(session.ContextWithTimeoutOnly(ctx, true))
	cancel()
	if err := l.Process(ctx, &transport.Link{}, nil); err != nil {
		t.Fatal(err)
	}
}
