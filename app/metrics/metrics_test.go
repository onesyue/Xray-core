package metrics

import (
	"context"
	"encoding/json"
	stdnet "net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/xtls/xray-core/app/dispatcher"
	"github.com/xtls/xray-core/app/proxyman"
	_ "github.com/xtls/xray-core/app/proxyman/inbound"
	"github.com/xtls/xray-core/app/proxyman/outbound"
	appstats "github.com/xtls/xray-core/app/stats"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/core"
	feature_outbound "github.com/xtls/xray-core/features/outbound"
)

func cleanupMetricsResource(t *testing.T, closeResource func() error) {
	t.Helper()
	t.Cleanup(func() {
		if err := closeResource(); err != nil {
			t.Error(err)
		}
	})
}

func TestMetricsMissingDependencies(t *testing.T) {
	if _, err := NewMetricsHandler(t.Context(), nil); err == nil {
		t.Fatal("accepted nil config")
	}
	if _, err := NewMetricsHandler(t.Context(), &Config{}); err == nil {
		t.Fatal("accepted a context without a core instance")
	}
	for _, p := range []*MetricsHandler{nil, {}, {tag: "pending", listen: "127.0.0.1:0"}} {
		if err := p.Start(); err == nil {
			t.Fatal("started without a usable configuration or manager")
		}
		if p.Snapshot() != (HandlerSnapshot{}) || p.DiagnosticSnapshot(true) != (RegistrySnapshot{Unavailable: 1}) {
			t.Fatal("unresolved handler reported available resources")
		}
		record := httptest.NewRecorder()
		p.httpHandler().ServeHTTP(record, httptest.NewRequest(http.MethodGet, "/debug/vars", nil))
		var result struct {
			Stats       map[string]map[string]any
			Observatory any
		}
		if record.Code != http.StatusOK || json.Unmarshal(record.Body.Bytes(), &result) != nil || result.Observatory != nil {
			t.Fatal("missing dependencies should produce a valid empty response")
		}
		for _, key := range []string{"inbound", "outbound", "user"} {
			if result.Stats[key] == nil || len(result.Stats[key]) != 0 {
				t.Fatalf("expected empty %s statistics", key)
			}
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestMetricsConcurrentRegistration(t *testing.T) {
	instance := new(core.Instance)
	cleanupMetricsResource(t, instance.Close)
	om, err := outbound.New(t.Context(), &proxyman.OutboundConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if err := instance.AddFeature(om); err != nil {
		t.Fatal(err)
	}
	obj, err := core.CreateObject(instance, &Config{Tag: "metrics", Listen: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	p := obj.(*MetricsHandler)
	cleanupMetricsResource(t, p.Close)
	if err := p.Start(); err == nil {
		t.Fatal("started before the feature callback ran")
	}
	manager, err := appstats.NewManager(t.Context(), &appstats.Config{})
	if err != nil {
		t.Fatal(err)
	}
	base, err := manager.RegisterCounter("inbound>>>stable>>>traffic>>>uplink")
	if err != nil {
		t.Fatal(err)
	}
	base.Set(42)
	const transient = "user>>>active>>>traffic>>>downlink"
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := instance.AddFeature(manager); err != nil {
			t.Error(err)
			return
		}
		if err := p.Start(); err != nil {
			t.Error(err)
			return
		}
		for range 100 {
			counter, err := manager.RegisterCounter(transient)
			if err != nil {
				t.Error(err)
				return
			}
			counter.Add(1)
			if err := manager.UnregisterCounter(transient); err != nil {
				t.Error(err)
				return
			}
		}
	})
	for range 2 {
		wg.Go(func() {
			for range 100 {
				s := p.DiagnosticSnapshot(true)
				if s != (RegistrySnapshot{Unavailable: 1}) && s != (RegistrySnapshot{Recognized: 1}) && s != (RegistrySnapshot{Recognized: 2}) {
					t.Errorf("inconsistent registry: %+v", s)
					return
				}
				state := p.Snapshot()
				if state.Registered && (!state.StatsAvailable || !state.Listening) {
					t.Errorf("partially published handler: %+v", state)
					return
				}
				if got := p.stats()["inbound"]["stable"]["uplink"]; state.StatsAvailable && got != 42 {
					t.Errorf("stable counter changed: %d", got)
					return
				}
			}
		})
	}
	wg.Wait()
	if got := p.Snapshot(); got != (HandlerSnapshot{StatsAvailable: true, Listening: true, Registered: true}) {
		t.Fatalf("registration incomplete: %+v", got)
	}
	if got := p.DiagnosticSnapshot(true); got != (RegistrySnapshot{Recognized: 1}) || base.Value() != 42 {
		t.Fatalf("unexpected final registry: %+v", got)
	}
}

func TestMetricsClosePreservesReplacement(t *testing.T) {
	manager, err := outbound.New(t.Context(), &proxyman.OutboundConfig{})
	if err != nil {
		t.Fatal(err)
	}
	cleanupMetricsResource(t, manager.Close)
	first := &MetricsHandler{ohm: manager, tag: "shared"}
	next := &MetricsHandler{ohm: manager, tag: "shared"}
	for _, p := range []*MetricsHandler{first, next} {
		if err := p.Start(); err != nil {
			t.Fatal(err)
		}
		cleanupMetricsResource(t, p.Close)
	}
	if first.Snapshot().Registered || !next.Snapshot().Registered {
		t.Fatal("snapshot did not distinguish tag ownership")
	}
	if err := first.Close(); err != nil || !next.Snapshot().Registered {
		t.Fatalf("closing the old handler disturbed its replacement: %v", err)
	}
	if err := next.Close(); err != nil || manager.GetHandler("shared") != nil {
		t.Fatalf("current handler was not removed: %v", err)
	}
}

// Claim the tag between the metrics handler's removal and registration.
type competingManager struct {
	*outbound.Manager
	winner *Outbound
}

func (m *competingManager) AddHandler(ctx context.Context, h feature_outbound.Handler) error {
	if err := m.Manager.AddHandler(ctx, m.winner); err != nil {
		return err
	}
	return m.Manager.AddHandler(ctx, h)
}

func TestMetricsFailedRegistrationKeepsWinner(t *testing.T) {
	manager, err := outbound.New(t.Context(), &proxyman.OutboundConfig{})
	if err != nil {
		t.Fatal(err)
	}
	cleanupMetricsResource(t, manager.Close)
	winner := &Outbound{tag: "shared", listener: testListener()}
	p := &MetricsHandler{
		tag: winner.tag, listen: pickMetricsListenAddress(t),
		ohm: &competingManager{Manager: manager, winner: winner},
	}
	cleanupMetricsResource(t, p.Close)
	if err := p.Start(); err == nil {
		t.Fatal("expected a duplicate tag error")
	}
	if manager.GetHandler(winner.tag) != winner || p.Snapshot() != (HandlerSnapshot{}) {
		t.Fatal("failed registration disturbed the winner or published resources")
	}
	listener, err := stdnet.Listen("tcp", p.listen)
	if err != nil {
		t.Fatalf("failed registration retained TCP listener: %v", err)
	}
	cleanupMetricsResource(t, listener.Close)
}

func TestMetricsCanRestartInSameProcess(t *testing.T) {
	for i := 0; i < 2; i++ {
		server := startMetricsTestServer(t)
		readMetricsVars(t, server)
		readMetricsPprof(t, server)
		if err := server.Close(); err != nil {
			t.Fatalf("failed to close metrics server: %v", err)
		}
	}
}

func TestMetricsCanRunMultipleInstancesInSameProcess(t *testing.T) {
	server1 := startMetricsTestServer(t)
	t.Cleanup(func() {
		_ = server1.Close()
	})
	server2 := startMetricsTestServer(t)
	t.Cleanup(func() {
		_ = server2.Close()
	})

	readMetricsVars(t, server1)
	readMetricsVars(t, server2)
}

func TestMetricsListenOnlyWithoutTagDoesNotRegisterOutbound(t *testing.T) {
	listen := pickMetricsListenAddress(t)
	server := startMetricsTestServerWithMetricsConfig(t, &Config{
		Listen: listen,
	})
	t.Cleanup(func() {
		_ = server.Close()
	})

	response, err := http.Get("http://" + listen + "/debug/vars")
	if err != nil {
		t.Fatalf("failed to read listen-only metrics: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("unexpected listen-only metrics status: %d", response.StatusCode)
	}

	outboundManager := server.GetFeature(feature_outbound.ManagerType()).(feature_outbound.Manager)
	if handlers := outboundManager.ListHandlers(context.Background()); len(handlers) != 0 {
		t.Fatalf("listen-only metrics registered outbound handlers: got %d, want 0", len(handlers))
	}
}

func startMetricsTestServer(t *testing.T) *core.Instance {
	return startMetricsTestServerWithMetricsConfig(t, &Config{
		Tag: "metrics_out",
	})
}

func startMetricsTestServerWithMetricsConfig(t *testing.T, metricsConfig *Config) *core.Instance {
	t.Helper()

	server, err := core.New(metricsTestConfig(metricsConfig))
	if err != nil {
		t.Fatalf("failed to create metrics server: %v", err)
	}
	if err := server.Start(); err != nil {
		_ = server.Close()
		t.Fatalf("failed to start metrics server: %v", err)
	}
	return server
}

func metricsTestConfig(metricsConfig *Config) *core.Config {
	return &core.Config{
		App: []*serial.TypedMessage{
			serial.ToTypedMessage(&dispatcher.Config{}),
			serial.ToTypedMessage(&proxyman.InboundConfig{}),
			serial.ToTypedMessage(&proxyman.OutboundConfig{}),
			serial.ToTypedMessage(&appstats.Config{}),
			serial.ToTypedMessage(metricsConfig),
		},
	}
}

func pickMetricsListenAddress(t *testing.T) string {
	t.Helper()

	listener, err := stdnet.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to pick metrics listen address: %v", err)
	}
	defer listener.Close()
	return listener.Addr().String()
}

func readMetricsVars(t *testing.T, server *core.Instance) {
	t.Helper()

	recorder := httptest.NewRecorder()
	metricsHandler(t, server).httpHandler().ServeHTTP(
		recorder,
		httptest.NewRequest(http.MethodGet, "/debug/vars", nil),
	)

	if recorder.Code != http.StatusOK {
		t.Fatalf("unexpected metrics vars status: %d", recorder.Code)
	}

	var payload map[string]interface{}
	if err := json.NewDecoder(recorder.Body).Decode(&payload); err != nil {
		t.Fatalf("failed to decode metrics vars: %v", err)
	}
	if _, found := payload["stats"]; !found {
		t.Fatal("metrics vars missing stats")
	}
	if _, found := payload["observatory"]; !found {
		t.Fatal("metrics vars missing observatory")
	}
}

func readMetricsPprof(t *testing.T, server *core.Instance) {
	t.Helper()

	recorder := httptest.NewRecorder()
	metricsHandler(t, server).httpHandler().ServeHTTP(
		recorder,
		httptest.NewRequest(http.MethodGet, "/debug/pprof/goroutine?debug=1", nil),
	)

	if recorder.Code != http.StatusOK {
		t.Fatalf("unexpected metrics pprof status: %d", recorder.Code)
	}
}

func metricsHandler(t *testing.T, server *core.Instance) *MetricsHandler {
	t.Helper()

	feature := server.GetFeature((*MetricsHandler)(nil))
	handler, ok := feature.(*MetricsHandler)
	if !ok || handler == nil {
		t.Fatal("metrics handler not registered")
	}
	return handler
}
