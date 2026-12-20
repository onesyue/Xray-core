package inbound

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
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

func TestDiagnosticsDisabled(t *testing.T) {
	ctx := t.Context()
	base := &diagnosticTestDispatcher{err: errors.New("dispatch failed")}
	if diagnosticsFromContext(ctx) != nil || withDiagnosticDispatcher(ctx, base) != base {
		t.Fatal("diagnostics enabled by default")
	}
	if n := testing.AllocsPerRun(1000, func() {
		if d := diagnosticsFromContext(ctx); d != nil {
			d.processErrors.Add(1)
		}
		_, _ = withDiagnosticDispatcher(ctx, base).Dispatch(ctx, net.Destination{})
		_ = roleInboundListenContext(nil, nil)
	}); n != 0 {
		t.Fatalf("disabled diagnostics allocated %v times per call", n)
	}
}

func TestDispatchDiagnostics(t *testing.T) {
	parent, outer := WithDiagnostics(t.Context())
	ctx, snapshot := WithDiagnostics(parent)
	base := &diagnosticTestDispatcher{link: new(transport.Link)}
	d := withDiagnosticDispatcher(ctx, base)
	dest := net.TCPDestination(net.LocalHostIP, 1)
	if got, err := d.Dispatch(ctx, dest); got != base.link || err != nil || d.DispatchLink(ctx, dest, got) != nil {
		t.Fatal("successful dispatch changed")
	}
	before := snapshot()
	base.err = errors.New("dispatch failed")
	var group sync.WaitGroup
	for range 32 {
		group.Go(func() {
			if got, err := d.Dispatch(ctx, dest); got != base.link || err != base.err || d.DispatchLink(ctx, dest, got) != base.err {
				t.Error("dispatch result changed")
			}
			_ = snapshot()
		})
	}
	group.Wait()
	if got := snapshot(); got != (DiagnosticSnapshot{DispatchErrors: 64}) || before != (DiagnosticSnapshot{}) || outer() != before {
		t.Fatalf("incorrect or shared diagnostics: %+v", got)
	}
}

func TestInboundConfigBoundaries(t *testing.T) {
	type nilContext struct{ context.Context }
	var typedNil *nilContext
	ctx, snapshot := WithDiagnostics(typedNil)
	if ctx.Err() != nil || snapshot() != (DiagnosticSnapshot{}) {
		t.Fatal("invalid diagnostics context")
	}
	rc := &proxyman.ReceiverConfig{StreamSettings: &internet.StreamConfig{SocketSettings: &internet.SocketConfig{}}}
	cfg := &core.InboundHandlerConfig{ReceiverSettings: serial.ToTypedMessage(rc), ProxySettings: serial.ToTypedMessage(rc)}
	for _, parent := range []context.Context{nil, typedNil, t.Context()} {
		if diagnosticsFromContext(parent) != nil {
			t.Fatal("unexpected diagnostics")
		}
		if _, err := NewHandler(parent, cfg); err == nil {
			t.Fatal("handler accepted missing core context")
		}
		if _, err := NewAlwaysOnInboundHandler(parent, "", rc, rc); err == nil {
			t.Fatal("always-on handler accepted missing core context")
		}
	}
	if _, err := NewAlwaysOnInboundHandler(ctx, "", rc, (*proxyman.ReceiverConfig)(nil)); err == nil || !strings.Contains(err.Error(), "入站处理器配置不完整") {
		t.Fatal("typed nil proxy config was not rejected at the boundary", err)
	}
	if up, down := getStatCounter(nil, "test"); up != nil || down != nil {
		t.Fatal("unexpected counters without a core instance")
	}
	for i, invalid := range []*proxyman.ReceiverConfig{
		{Listen: &net.IPOrDomain{}},
		{StreamSettings: &internet.StreamConfig{Address: &net.IPOrDomain{Address: (*net.IPOrDomain_Ip)(nil)}}},
		{PortList: &net.PortList{Range: []*net.PortRange{{}, nil}}},
		{PortList: &net.PortList{Range: []*net.PortRange{{From: 2, To: 1}}}},
		{PortList: &net.PortList{Range: []*net.PortRange{{To: 65536}}}},
		{StreamSettings: &internet.StreamConfig{TransportSettings: []*internet.TransportConfig{nil}}},
		{StreamSettings: &internet.StreamConfig{SecuritySettings: []*serial.TypedMessage{nil}}},
		{StreamSettings: &internet.StreamConfig{Tcpmasks: []*serial.TypedMessage{nil}}},
		{StreamSettings: &internet.StreamConfig{Udpmasks: []*serial.TypedMessage{nil}}},
		{SniffingSettings: &proxyman.SniffingConfig{DomainsExcluded: []*geodata.DomainRule{nil}}},
		{SniffingSettings: &proxyman.SniffingConfig{IpsExcluded: []*geodata.IPRule{nil}}},
	} {
		if err := validateReceiverConfig(invalid); err == nil {
			t.Errorf("accepted invalid receiver config %d", i)
		}
	}
}
