package outbound

import (
	"testing"

	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/transport"
)

func TestGatewayValidation(t *testing.T) {
	ip := net.NewIPOrDomain(net.LocalHostIP)
	origin := net.NewIPOrDomain(net.DomainAddress("origin"))
	for _, cfg := range []*proxyman.SenderConfig{
		{}, {Via: origin}, {Via: ip, ViaCidr: "32"}, {Via: net.NewIPOrDomain(net.LocalHostIPv6), ViaCidr: "128"},
	} {
		if err := validateGateway(cfg); err != nil {
			t.Fatal("valid gateway rejected")
		}
	}
	for _, cfg := range []*proxyman.SenderConfig{
		{Via: new(net.IPOrDomain)}, {ViaCidr: "1"}, {Via: origin, ViaCidr: "8"}, {Via: ip, ViaCidr: "33"},
	} {
		if validateGateway(cfg) == nil {
			t.Fatal("malformed gateway accepted")
		}
	}
	if ParseRandomIP(net.LocalHostIP, "32") != net.LocalHostIP || ParseRandomIP(net.LocalHostIP, "bad") != nil ||
		ParseRandomIP(net.LocalHostDomain, "1") != nil || ParseRandomIP(nil, "1") != nil {
		t.Fatal("unexpected gateway selection")
	}
}

func TestMissingOutboundSettingsAndSession(t *testing.T) {
	for _, cfg := range []*core.OutboundHandlerConfig{nil, {}} {
		if _, err := NewHandler(t.Context(), cfg); err == nil {
			t.Fatal("accepted missing outbound proxy")
		}
	}
	h := &Handler{senderSettings: &proxyman.SenderConfig{Via: net.NewIPOrDomain(net.LocalHostIP)}}
	for _, obs := range [][]*session.Outbound{nil, {nil}} {
		ctx := session.ContextWithOutbounds(t.Context(), obs)
		if _, err := h.Dial(ctx, net.Destination{}); err == nil {
			t.Fatal("dial attempted without a gateway session")
		}
		reader, writer := new(buf.MultiBufferContainer), new(buf.MultiBufferContainer)
		reader.Write([]byte("in"))
		writer.Write([]byte("out"))
		h.Dispatch(ctx, &transport.Link{Reader: reader, Writer: writer})
		if reader.Len() != 0 || writer.Len() != 0 {
			t.Fatal("invalid dispatch did not interrupt both sides")
		}
	}
}
