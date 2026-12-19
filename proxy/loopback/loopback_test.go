package loopback

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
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
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := session.ContextWithOutbounds(t.Context(), test.outbounds)
			d := new(recordingDispatcher)
			l := &Loopback{dispatcherInstance: d}
			require.Error(t, l.Process(ctx, nil, nil))
			require.Zero(t, d.calls)
		})
	}
}

type recordingDispatcher struct {
	routing.Dispatcher
	ctx   context.Context
	calls int
}

func (d *recordingDispatcher) DispatchLink(ctx context.Context, _ net.Destination, _ *transport.Link) error {
	d.ctx = ctx
	d.calls++
	return nil
}

func TestLoopbackNilConfig(t *testing.T) {
	require.Error(t, new(Loopback).init(nil, &recordingDispatcher{}))
}

func TestLoopbackInboundTag(t *testing.T) {
	for _, tc := range []struct {
		name, tag   string
		withInbound bool
	}{
		{"clear", "", true},
		{"replace", "next", true},
		{"whitespace", "  ", false},
		{"no inbound", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := new(recordingDispatcher)
			l := new(Loopback)
			require.NoError(t, l.init(&Config{InboundTag: tc.tag}, d))
			ob := &session.Outbound{Target: net.TCPDestination(net.LocalHostIP, 80)}
			ctx := session.ContextWithOutbounds(t.Context(), []*session.Outbound{ob})
			original := &session.Inbound{Tag: "upstream"}
			if tc.withInbound {
				ctx = session.ContextWithInbound(ctx, original)
			}
			require.NoError(t, l.Process(ctx, &transport.Link{}, nil))
			require.Equal(t, 1, d.calls)
			got := session.InboundFromContext(d.ctx)
			require.NotNil(t, got)
			require.NotSame(t, original, got)
			require.Equal(t, tc.tag, got.Tag)
			require.Equal(t, "upstream", original.Tag)
			require.True(t, session.ContentFromContext(d.ctx).SkipDNSResolve)
		})
	}
}
