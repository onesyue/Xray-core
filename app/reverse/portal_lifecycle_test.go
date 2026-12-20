package reverse

import (
	"context"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/mux"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/pipe"
)

func TestPortalMissingMetadata(t *testing.T) {
	for _, tc := range []struct {
		name      string
		outbounds []*session.Outbound
	}{
		{"empty", nil}, {"nil last", []*session.Outbound{nil}}, {"no address", []*session.Outbound{{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := session.ContextWithOutbounds(context.Background(), tc.outbounds)
			if new(Portal).HandleConnection(ctx, nil) == nil {
				t.Fatal("accepted incomplete metadata")
			}
		})
	}
}

func TestPickerClose(t *testing.T) {
	p, err := NewStaticMuxPicker()
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	add := func() *PortalWorker {
		r, _ := pipe.New()
		client, err := mux.NewClientWorker(transport.Link{Reader: r, Writer: buf.Discard}, mux.ClientStrategy{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = client.Close() })
		w, err := NewPortalWorker(client)
		if err != nil {
			t.Fatal(err)
		}
		p.AddWorker(w)
		return w
	}
	first := add()
	first.draining.Store(true)
	if got, err := p.PickAvailable(); err != nil || got != first.client {
		t.Fatal("draining fallback unavailable")
	}
	second := add()
	if got, err := p.PickAvailable(); err != nil || got != second.client {
		t.Fatal("active worker was not preferred")
	}
	_ = p.Close()
	late := add()
	if !first.Closed() || !second.Closed() || !late.Closed() {
		t.Fatal("picker retained workers")
	}
	if got, err := p.PickAvailable(); err == nil || got != nil {
		t.Fatal("picker accepted a late worker")
	}
}

type portalManager struct{ outbound.Manager }

func (portalManager) AddHandler(context.Context, outbound.Handler) error { return nil }
func (portalManager) RemoveHandler(context.Context, string) error        { return nil }

func TestPortalRestart(t *testing.T) {
	p, err := NewPortal(&PortalConfig{Tag: "test", Domain: "sample.invalid"}, portalManager{})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	for range 2 {
		if p.Start() != nil || p.picker.closed {
			t.Fatal("portal did not reopen picker")
		}
		if p.Close() != nil || !p.picker.closed {
			t.Fatal("portal did not stop picker")
		}
	}
}
