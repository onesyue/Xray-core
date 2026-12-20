package outbound_test

import (
	"context"
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/transport/internet/stat"
)

// Embedding a nil Handler makes any call other than Tag fail.
type handler struct {
	outbound.Handler
	tag string
}

func (h handler) Tag() string { return h.tag }

type dialingHandler struct{ handler }

func (dialingHandler) Dial(context.Context, net.Destination) (stat.Connection, error) {
	panic("must not dial")
}

type selectingHandler struct {
	handler
	outbound.HandlerSelector
}

func TestSummarizeHandler(t *testing.T) {
	for _, tc := range []struct {
		name string
		h    outbound.Handler
		want outbound.HandlerSummary
	}{
		{"nil", nil, outbound.HandlerSummary{}},
		{"typed nil", (*dialingHandler)(nil), outbound.HandlerSummary{}},
		{"empty tag", handler{}, outbound.HandlerSummary{Present: true}},
		{"space is a tag", handler{tag: " "}, outbound.HandlerSummary{Present: true, HasTag: true}},
		{"untagged selector", selectingHandler{}, outbound.HandlerSummary{Present: true, CanSelect: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := outbound.SummarizeHandler(tc.h); got != tc.want {
				t.Fatalf("summary = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestSummarizeHandlerConcurrent(t *testing.T) {
	h := &dialingHandler{handler{tag: "private\nroute"}}
	want := outbound.HandlerSummary{Present: true, HasTag: true, CanDial: true}
	for range 4 {
		t.Run("reader", func(t *testing.T) {
			t.Parallel()
			if got := outbound.SummarizeHandler(h); got != want {
				t.Errorf("summary = %+v, want %+v", got, want)
			}
		})
	}
}
