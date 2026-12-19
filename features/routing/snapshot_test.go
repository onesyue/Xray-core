package routing_test

import (
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/dns"
	"github.com/xtls/xray-core/features/routing"
	routingdns "github.com/xtls/xray-core/features/routing/dns"
	routingsession "github.com/xtls/xray-core/features/routing/session"
)

type unexpectedDNS struct {
	dns.Client
}

func (unexpectedDNS) LookupIP(string, dns.IPOption) ([]net.IP, uint32, error) {
	panic("snapshot triggered a DNS lookup")
}

func TestSnapshotContext(t *testing.T) {
	for _, ctx := range []routing.Context{nil, (*routingdns.ResolvableContext)(nil), &routingdns.ResolvableContext{}} {
		if got := routing.SnapshotContext(ctx); got != (routing.ContextSnapshot{}) {
			t.Errorf("missing context: %+v", got)
		}
	}

	ctx := &routingsession.Context{
		Inbound:  &session.Inbound{Tag: "private", User: &protocol.MemoryUser{Email: "name@example.test"}},
		Outbound: &session.Outbound{Target: net.TCPDestination(net.DomainAddress("private.test"), 443)},
		Content: &session.Content{
			Protocol: "private", Attributes: map[string]string{"header": "secret"}, SkipDNSResolve: true,
		},
	}
	got := routing.SnapshotContext(routingdns.ContextWithDNSClient(ctx, unexpectedDNS{}))
	want := routing.ContextSnapshot{
		Network: net.Network_TCP, HasInboundTag: true, HasTargetDomain: true,
		HasProtocol: true, HasUser: true, AttributeCount: 1, SkipDNSResolve: true,
	}
	if got != want || ctx.Content.Attributes["header"] != "secret" {
		t.Fatalf("snapshot = %+v, want %+v with unchanged attributes", got, want)
	}
	ctx.Content.Attributes["another"] = "value"
	ctx.Inbound.User.Email = ""
	if got != want {
		t.Fatal("snapshot changed with the session")
	}
}
