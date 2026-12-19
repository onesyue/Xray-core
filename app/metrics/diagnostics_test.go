package metrics

import (
	"context"
	"testing"

	"github.com/xtls/xray-core/app/observatory"
	"github.com/xtls/xray-core/features/extension"
	"github.com/xtls/xray-core/features/stats"
	"google.golang.org/protobuf/proto"
)

type diagnosticRegistry struct {
	stats.Manager
	visits int
}

func (r *diagnosticRegistry) VisitCounters(visit func(string, stats.Counter) bool) {
	r.visits++
	// Any access to a counter value would panic.
	counter := struct{ stats.Counter }{}
	for _, name := range []string{
		"inbound>>>one>>>traffic>>>uplink", "user>>>two>>>traffic>>>downlink",
		"outbound>>>three>>>traffic>>>uplink", "custom>>>four>>>event>>>count",
		"", "user>>>>>>traffic>>>uplink", "user>>>extra>>>traffic>>>uplink>>>tail",
	} {
		if !visit(name, counter) {
			return
		}
	}
	visit("absent", nil)
}

func TestRegistryDiagnosticSnapshot(t *testing.T) {
	registry := &diagnosticRegistry{}
	p := &MetricsHandler{statsManager: registry}
	if p.DiagnosticSnapshot(false) != (RegistrySnapshot{}) || registry.visits != 0 {
		t.Fatal("disabled snapshot visited registry")
	}
	want := RegistrySnapshot{Recognized: 3, Other: 1, Malformed: 3, Missing: 1}
	if got := p.DiagnosticSnapshot(true); got != want || registry.visits != 1 {
		t.Fatalf("unexpected counts: %+v", got)
	}
	if (&MetricsHandler{}).DiagnosticSnapshot(true) != (RegistrySnapshot{Unavailable: 1}) {
		t.Fatal("missing registry not reported")
	}
	if (&MetricsHandler{statsManager: stats.NoopManager{}}).DiagnosticSnapshot(true) != (RegistrySnapshot{}) {
		t.Fatal("empty registry reported entries")
	}
}

type observationSource struct {
	extension.Observatory
	msg proto.Message
}

func (s observationSource) GetObservation(ctx context.Context) (proto.Message, error) {
	return s.msg, ctx.Err()
}

func TestReadObservation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if readObservation(ctx, observationSource{}) != context.Canceled {
		t.Fatal("request cancellation lost")
	}
	if readObservation(t.Context(), observationSource{msg: &Config{}}) != nil {
		t.Fatal("unexpected message accepted")
	}
	source := observationSource{msg: &observatory.ObservationResult{Status: []*observatory.OutboundStatus{nil, {OutboundTag: "sample", Alive: true}}}}
	got := readObservation(t.Context(), source).(map[string]*observatory.OutboundStatus)
	if len(got) != 1 || !got["sample"].Alive {
		t.Fatal("valid observation lost")
	}
}
