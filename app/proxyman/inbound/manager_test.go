package inbound

import (
	"context"
	"io"
	"testing"

	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/core"
)

type failedHandler struct {
	drainTestHandler
	manager *Manager
}

func (h *failedHandler) Start() error {
	if len(h.manager.ListHandlers(context.Background())) != 0 {
		return io.ErrUnexpectedEOF
	}
	return io.ErrClosedPipe
}

func TestDynamicInboundRollback(t *testing.T) {
	ctx := context.Background()
	m, err := New(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Start(); err != nil {
		t.Fatal(err)
	}
	if m.AddHandler(ctx, nil) == nil {
		t.Fatal("accepted a nil handler")
	}
	for _, tag := range []string{"", "retry"} {
		h := &failedHandler{drainTestHandler: drainTestHandler{tag: tag}, manager: m}
		if m.AddHandler(ctx, h) != io.ErrClosedPipe || h.closed.Load() != 1 || len(m.ListHandlers(ctx)) != 0 {
			t.Fatal("failed start was visible or leaked resources")
		}
	}
	h := &drainTestHandler{tag: "retry"}
	if err := m.AddHandler(ctx, h); err != nil {
		t.Fatal(err)
	}
	if err := m.RemoveHandler(ctx, h.tag); err != nil || h.closed.Load() != 1 || h.started.Load() != 1 {
		t.Fatal("retry did not start and close exactly once")
	}
}

func TestIncompleteInboundConfig(t *testing.T) {
	for _, cfg := range []*core.InboundHandlerConfig{nil, {}} {
		if _, err := NewHandler(context.Background(), cfg); err == nil {
			t.Fatal("incomplete inbound accepted")
		}
	}
}

func TestRejectInvalidListenerBeforeStartup(t *testing.T) {
	for _, cfg := range []*proxyman.ReceiverConfig{
		nil, {Listen: new(net.IPOrDomain)},
		{PortList: &net.PortList{Range: []*net.PortRange{nil}}},
		{PortList: &net.PortList{Range: []*net.PortRange{{From: 2, To: 1}}}},
		{PortList: &net.PortList{Range: []*net.PortRange{{To: ^uint32(0)}}}},
	} {
		if _, err := NewAlwaysOnInboundHandler(t.Context(), "", cfg, nil); err == nil {
			t.Fatal("malformed listener accepted")
		}
	}
}

type closingInbound struct {
	drainTestHandler
	m *Manager
}

func (h *closingInbound) Close() error {
	h.closed.Add(1)
	if len(h.m.ListHandlers(context.Background())) != 0 {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func TestInboundCloseDetachesBeforeCallbacks(t *testing.T) {
	m, err := New(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	h := &closingInbound{drainTestHandler: drainTestHandler{tag: "closing"}, m: m}
	if err := m.AddHandler(t.Context(), h); err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if m.RemoveHandler(t.Context(), h.tag) == nil || h.closed.Load() != 1 {
		t.Fatal("detached handler closed twice")
	}
}
