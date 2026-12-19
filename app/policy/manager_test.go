package policy_test

import (
	"context"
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

func TestSnapshotDetached(t *testing.T) {
	cfg := &Config{
		Level: map[uint32]*Policy{
			1: nil,
			2: {
				Timeout: &Policy_Timeout{Handshake: &Second{}},
				Stats:   &Policy_Stats{UserOnline: true},
				Buffer:  &Policy_Buffer{Connection: -1},
			},
		},
		System: &SystemPolicy{Stats: &SystemPolicy_Stats{OutboundDownlink: true}},
	}
	m, err := New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	want := policy.SessionDefault()
	want.Timeouts.Handshake = 0
	want.Stats.UserOnline = true
	want.Buffer.PerConnection = -1
	cfg.Level[2].Stats.UserOnline = false
	cfg.System.Stats.OutboundDownlink = false

	s := m.Snapshot()
	if s.Levels[2] != want || !s.System.Stats.OutboundDownlink {
		t.Fatal("configuration mutations affected the effective policy")
	}
	if s.Default != m.ForLevel(3) || s.Levels[1] != s.Default || len(s.Levels) != 2 {
		t.Fatal("unexpected fallback or configured levels")
	}
	delete(s.Levels, 2)
	s.System.Stats.OutboundDownlink = false
	if m.ForLevel(2) != want || !m.ForSystem().Stats.OutboundDownlink {
		t.Fatal("snapshot mutations affected the manager")
	}
	for range 4 {
		t.Run("concurrent", func(t *testing.T) {
			t.Parallel()
			view := m.Snapshot()
			if view.Levels[2] != want || view.System != m.ForSystem() {
				t.Fatal("inconsistent snapshot")
			}
			delete(view.Levels, 2)
		})
	}
}

func TestPolicyWithoutSystemStats(t *testing.T) {
	for _, cfg := range []*Config{nil, {}, {System: &SystemPolicy{}}} {
		m, err := New(context.Background(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		if m.ForSystem() != (policy.System{}) || m.ForLevel(0) != policy.SessionDefault() {
			t.Fatal("missing values must preserve defaults")
		}
	}
}
