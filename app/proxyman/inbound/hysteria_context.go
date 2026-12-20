//go:build !yue_profile_vless

package inbound

import (
	"context"

	"github.com/xtls/xray-core/proxy"
	hysteria_proxy "github.com/xtls/xray-core/proxy/hysteria"
	"github.com/xtls/xray-core/transport/internet/hysteria"
)

func roleInboundListenContext(inbound proxy.Inbound, d *diagnostics) context.Context {
	ctx := context.Background()
	server, _ := inbound.(*hysteria_proxy.Server)
	if server == nil {
		return ctx
	}
	validator := server.HysteriaInboundValidator()
	if validator == nil {
		return ctx
	}
	if d != nil {
		d.hysteriaBindings.Add(1)
	}
	return hysteria.ContextWithValidator(ctx, validator)
}
