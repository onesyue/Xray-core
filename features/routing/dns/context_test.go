package dns

import (
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	routingsession "github.com/xtls/xray-core/features/routing/session"
)

func TestMissingDNSInputs(t *testing.T) {
	empty := ContextWithDNSClient(nil, nil)
	if empty.GetTargetIPs() != nil || empty.GetTargetDomain() != "" || empty.GetSkipDNSResolve() {
		t.Fatal("expected an empty context")
	}
	for _, ctx := range []*ResolvableContext{nil, {}} {
		if ctx.GetTargetIPs() != nil {
			t.Fatal("unexpected IPs without a context")
		}
	}

	ip := net.IP{192, 0, 2, 1}
	ctx := &routingsession.Context{Outbound: &session.Outbound{
		Target:      net.TCPDestination(net.IPAddress(ip), 443),
		RouteTarget: net.TCPDestination(net.DomainAddress("target.test"), 443),
	}}
	ips := ContextWithDNSClient(ctx, nil).GetTargetIPs()
	if len(ips) != 1 || !ips[0].Equal(ip) {
		t.Fatalf("missing DNS client lost the target IP: %v", ips)
	}
}
