package session

import (
	"context"
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/routing"
)

func TestEmptyRoutingContext(t *testing.T) {
	var missing context.Context
	for _, ctx := range []routing.Context{AsRoutingContext(missing), AsRoutingContext(context.Background()), (*Context)(nil)} {
		if ctx.GetNetwork() != net.Network_Unknown || ctx.GetTargetDomain() != "" ||
			ctx.GetSourceIPs() != nil || ctx.GetLocalIPs() != nil || ctx.GetTargetIPs() != nil ||
			ctx.GetSourcePort() != 0 || ctx.GetLocalPort() != 0 || ctx.GetTargetPort() != 0 ||
			ctx.GetProtocol() != "" || ctx.GetUser() != "" || ctx.GetInboundTag() != "" ||
			ctx.GetVlessRoute() != 0 || ctx.GetAttributes() != nil || ctx.GetSkipDNSResolve() {
			t.Fatal("expected an empty routing context")
		}
	}
}

func TestRoutingContextPartialSession(t *testing.T) {
	partial := net.Destination{Network: net.Network_TCP, Port: 80}
	ctx := session.ContextWithInbound(context.Background(), &session.Inbound{Tag: "in", Source: partial, Local: partial})
	ctx = session.ContextWithContent(ctx, &session.Content{Protocol: "http"})
	for _, outbounds := range [][]*session.Outbound{{}, {nil}, {{Target: partial}}} {
		r := AsRoutingContext(session.ContextWithOutbounds(ctx, outbounds))
		if r.GetInboundTag() != "in" || r.GetProtocol() != "http" || r.GetTargetDomain() != "" ||
			r.GetTargetIPs() != nil || r.GetSourceIPs() != nil || r.GetLocalIPs() != nil {
			t.Fatal("partial session lost metadata or returned a missing address")
		}
	}

	target := net.TCPDestination(net.DomainAddress("target.test"), 443)
	r := AsRoutingContext(session.ContextWithOutbounds(ctx, []*session.Outbound{{}, {Target: target, RouteTarget: partial}}))
	if r.GetTargetDomain() != "target.test" || r.GetTargetPort() != 443 {
		t.Fatal("expected the last outbound's target")
	}
}
