package loopback

import (
	"context"
	"errors"
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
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
			if err := new(Loopback).Process(ctx, nil, nil); err == nil {
				t.Fatal("missing target accepted")
			}
		})
	}
}
