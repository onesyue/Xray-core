package inbound_test

import (
	"testing"

	"github.com/xtls/xray-core/features/inbound"
)

// Embedding a nil Handler makes any call other than Tag fail.
type handler struct {
	inbound.Handler
	tag string
}

func (h handler) Tag() string { return h.tag }

type drainingHandler struct{ handler }

func (drainingHandler) StopAccepting() error { panic("must not drain") }

func TestSummarizeHandler(t *testing.T) {
	for _, tc := range []struct {
		name string
		h    inbound.Handler
		want inbound.HandlerSummary
	}{
		{"nil", nil, inbound.HandlerSummary{}},
		{"typed nil", (*drainingHandler)(nil), inbound.HandlerSummary{}},
		{"empty tag", handler{}, inbound.HandlerSummary{Present: true}},
		{"space is a tag", handler{tag: " "}, inbound.HandlerSummary{Present: true, HasTag: true}},
		{"untagged draining", drainingHandler{}, inbound.HandlerSummary{Present: true, CanStopAccepting: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := inbound.SummarizeHandler(tc.h); got != tc.want {
				t.Fatalf("summary = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestSummarizeHandlerConcurrent(t *testing.T) {
	h := &drainingHandler{handler{tag: "private\nlistener"}}
	want := inbound.HandlerSummary{Present: true, HasTag: true, CanStopAccepting: true}
	for range 4 {
		t.Run("reader", func(t *testing.T) {
			t.Parallel()
			if got := inbound.SummarizeHandler(h); got != want {
				t.Errorf("summary = %+v, want %+v", got, want)
			}
		})
	}
}
