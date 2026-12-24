package policy_test

import (
	"context"
	"math"
	"sync"
	"testing"
	"time"

	. "github.com/xtls/xray-core/app/policy"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/features/policy"
)

func TestPolicyMissingConfig(t *testing.T) {
	empty, err := New(t.Context(), nil)
	common.Must(err)
	for _, tc := range []struct {
		name string
		m    *Instance
	}{
		{"nil manager", nil},
		{"nil config", empty},
		{"zero manager", &Instance{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.m.SetDiagnosticsEnabled(true)
			if p, ok := tc.m.LevelSnapshot(0); ok || p != policy.SessionDefault() {
				t.Fatalf("unexpected level snapshot: %+v, %v", p, ok)
			}
			if tc.m.DiagnosticSnapshot() != (PolicySnapshot{}) {
				t.Fatal("inspecting a level recorded a fallback")
			}
			if tc.m.ForLevel(0) != policy.SessionDefault() || tc.m.ForSystem() != (policy.System{}) {
				t.Fatal("missing configuration did not resolve to defaults")
			}
		})
	}
}

func TestPolicyLevelBounds(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int32
		want int32
	}{
		{"minimum", math.MinInt32, -1},
		{"below unlimited", -2, -1},
		{"unlimited", -1, -1},
		{"zero", 0, 0},
		{"one byte", 1, 1},
		{"maximum", math.MaxInt32, math.MaxInt32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &Policy{
				Timeout: &Policy_Timeout{
					Handshake: &Second{}, ConnectionIdle: &Second{Value: math.MaxUint32},
					DownlinkOnly: &Second{}, UplinkOnly: &Second{Value: 2},
				},
				Buffer: &Policy_Buffer{Connection: tc.size},
			}
			m, err := New(t.Context(), &Config{Level: map[uint32]*Policy{math.MaxUint32: p}})
			common.Must(err)
			want := policy.SessionDefault()
			want.Timeouts = policy.Timeout{ConnectionIdle: math.MaxUint32 * time.Second, UplinkOnly: 2 * time.Second}
			want.Buffer.PerConnection = tc.want
			if got := m.ForLevel(math.MaxUint32); got != want {
				t.Fatalf("session = %+v, want %+v", got, want)
			}
			if p.Buffer.Connection != tc.size {
				t.Fatal("conversion mutated the configured buffer")
			}
		})
	}
}

func TestPolicyLevelSnapshot(t *testing.T) {
	config := &Config{
		Level:  map[uint32]*Policy{0: {}, 1: nil, 2: {Timeout: &Policy_Timeout{UplinkOnly: &Second{}}}},
		System: &SystemPolicy{},
	}
	m, err := New(t.Context(), config)
	common.Must(err)
	m.SetDiagnosticsEnabled(true)
	if m.ForSystem() != (policy.System{}) {
		t.Fatal("missing system statistics should default to off")
	}
	want := policy.SessionDefault()
	if p, ok := m.LevelSnapshot(0); !ok || p != want {
		t.Fatalf("empty policy = %+v, configured = %v", p, ok)
	}
	if p, ok := m.LevelSnapshot(1); ok || p != want {
		t.Fatalf("nil policy = %+v, configured = %v", p, ok)
	}
	want.Timeouts.UplinkOnly = 0
	if p, ok := m.LevelSnapshot(2); !ok || p != want {
		t.Fatalf("partial policy = %+v, configured = %v", p, ok)
	}
	if got := m.DiagnosticSnapshot(); got != (PolicySnapshot{ConfiguredLevels: 2}) {
		t.Fatalf("inspection changed diagnostics: %+v", got)
	}
	if m.ForLevel(1) != policy.SessionDefault() || m.DiagnosticSnapshot().FallbackHits != 1 {
		t.Fatal("nil policy should use and count the fallback")
	}
}

func TestPolicyOwnsConfigValues(t *testing.T) {
	level := &Policy{Stats: &Policy_Stats{UserOnline: true, UserUplink: true}}
	system := &SystemPolicy{Stats: &SystemPolicy_Stats{OutboundDownlink: true}}
	m, err := New(t.Context(), &Config{Level: map[uint32]*Policy{0: level}, System: system})
	common.Must(err)
	want := policy.SessionDefault()
	want.Stats = policy.Stats{UserOnline: true, UserUplink: true}
	wantSystem := policy.System{Stats: policy.SystemStats{OutboundDownlink: true}}
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 100 {
			level.Stats.UserOnline = i%2 == 0
			system.Stats.OutboundDownlink = i%2 == 0
		}
	})
	for range 100 {
		if m.ForLevel(0) != want || m.ForSystem() != wantSystem {
			t.Error("manager retained mutable configuration")
			break
		}
	}
	wg.Wait()
	if m.ForLevel(0) != want || m.ForSystem() != wantSystem {
		t.Fatal("configuration edits changed the effective policy")
	}
}

func TestPolicy(t *testing.T) {
	manager, err := New(context.Background(), &Config{
		Level: map[uint32]*Policy{
			0: {
				Timeout: &Policy_Timeout{
					Handshake: &Second{
						Value: 2,
					},
				},
			},
		},
	})
	common.Must(err)

	pDefault := policy.SessionDefault()

	{
		p := manager.ForLevel(0)
		if p.Timeouts.Handshake != 2*time.Second {
			t.Error("expect 2 sec timeout, but got ", p.Timeouts.Handshake)
		}
		if p.Timeouts.ConnectionIdle != pDefault.Timeouts.ConnectionIdle {
			t.Error("expect ", pDefault.Timeouts.ConnectionIdle, " sec timeout, but got ", p.Timeouts.ConnectionIdle)
		}
	}

	{
		p := manager.ForLevel(1)
		if p.Timeouts.Handshake != pDefault.Timeouts.Handshake {
			t.Error("expect ", pDefault.Timeouts.Handshake, " sec timeout, but got ", p.Timeouts.Handshake)
		}
	}
}

func TestPolicyDiagnostics(t *testing.T) {
	m, err := New(t.Context(), &Config{Level: map[uint32]*Policy{
		0: {Timeout: &Policy_Timeout{Handshake: &Second{Value: 2}}},
	}})
	common.Must(err)
	wantDefault := policy.SessionDefault()
	if m.ForLevel(1) != wantDefault || m.DiagnosticSnapshot() != (PolicySnapshot{}) {
		t.Fatal("diagnostics should be off by default")
	}
	m.SetDiagnosticsEnabled(true)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for i := range 50 {
				if m.ForLevel(0).Timeouts.Handshake != 2*time.Second || m.ForLevel(uint32(i+1)) != wantDefault {
					t.Error("diagnostics changed policy resolution")
					return
				}
				_ = m.DiagnosticSnapshot()
			}
		})
	}
	wg.Wait()
	m.SetDiagnosticsEnabled(true)
	want := PolicySnapshot{ConfiguredLevels: 1, FallbackHits: 400}
	if got := m.DiagnosticSnapshot(); got != want {
		t.Fatalf("fallback accounting = %+v, want %+v", got, want)
	}
	m.SetDiagnosticsEnabled(false)
	if m.DiagnosticSnapshot() != (PolicySnapshot{}) {
		t.Fatal("disabled diagnostics exposed counts")
	}
	m.SetDiagnosticsEnabled(true)
	if m.DiagnosticSnapshot().FallbackHits != 0 {
		t.Fatal("fallback counts survived disable")
	}
}
