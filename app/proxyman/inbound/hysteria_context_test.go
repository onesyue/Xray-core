//go:build !yue_profile_vless

package inbound

import (
	"context"
	"errors"
	"testing"

	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/proxy"
	hysteriaProxy "github.com/xtls/xray-core/proxy/hysteria"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/hysteria"
)

type diagnosticTestDispatcher struct {
	link *transport.Link
	err  error
}

func (*diagnosticTestDispatcher) Type() any    { return routing.DispatcherType() }
func (*diagnosticTestDispatcher) Start() error { return nil }
func (*diagnosticTestDispatcher) Close() error { return nil }
func (d *diagnosticTestDispatcher) Dispatch(context.Context, net.Destination) (*transport.Link, error) {
	return d.link, d.err
}

func (d *diagnosticTestDispatcher) DispatchLink(context.Context, net.Destination, *transport.Link) error {
	return d.err
}

func TestHysteriaListenDiagnostics(t *testing.T) {
	ctx, snapshot := WithDiagnostics(t.Context())
	d := diagnosticsFromContext(ctx)
	for _, p := range []proxy.Inbound{nil, (*hysteriaProxy.Server)(nil), new(hysteriaProxy.Server), new(countedInbound)} {
		if listen := roleInboundListenContext(p, d); listen == nil || hysteria.ValidatorFromContext(listen) != nil {
			t.Fatal("bound an invalid validator")
		}
	}
	instance, err := core.NewWithContext(ctx, &core.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := instance.Close(); err != nil {
			t.Error(err)
		}
	})
	dispatcher := &diagnosticTestDispatcher{err: errors.New("dispatch failed")}
	if err := instance.AddFeature(dispatcher); err != nil {
		t.Fatal(err)
	}
	obj, err := core.CreateObject(instance, &core.InboundHandlerConfig{
		ReceiverSettings: serial.ToTypedMessage(&proxyman.ReceiverConfig{
			StreamSettings: &internet.StreamConfig{ProtocolName: "hysteria"},
			PortList:       &net.PortList{Range: []*net.PortRange{{From: 1, To: 1}}},
		}),
		ProxySettings: serial.ToTypedMessage(&hysteriaProxy.ServerConfig{}),
	})
	if err != nil {
		t.Fatal(err)
	}
	h := obj.(*AlwaysOnInboundHandler)
	t.Cleanup(func() {
		if err := h.Close(); err != nil {
			t.Error(err)
		}
	})
	w := h.workers[0].(*tcpWorker)
	validator := w.proxy.(*hysteriaProxy.Server).HysteriaInboundValidator()
	for _, counters := range []*diagnostics{nil, diagnosticsFromContext(w.ctx)} {
		listen := roleInboundListenContext(w.proxy, counters)
		if validator == nil || hysteria.ValidatorFromContext(listen) != validator || diagnosticsFromContext(listen) != nil {
			t.Fatal("listener must receive only the server validator")
		}
	}
	if _, err := w.dispatcher.Dispatch(ctx, net.TCPDestination(net.LocalHostIP, 1)); err != dispatcher.err {
		t.Fatal("worker lost dispatch error")
	}
	if got := snapshot(); got != (DiagnosticSnapshot{HysteriaBindings: 1, DispatchErrors: 1}) {
		t.Fatalf("unexpected handler diagnostics: %+v", got)
	}
}
