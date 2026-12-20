package policy_test

import (
	"context"
	"sync"
	"testing"
	"time"

	. "github.com/xtls/xray-core/app/policy"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/features/policy"
)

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
