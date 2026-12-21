package policy

import (
	"context"
	"sync/atomic"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/features/policy"
)

// Instance is an instance of Policy manager.
type Instance struct {
	// Convert the caller's configuration once. Readers share only immutable values.
	levels    map[uint32]policy.Session
	system    policy.System
	fallbacks atomic.Pointer[atomic.Uint64]
}

// PolicySnapshot summarizes level resolution without recording requested levels.
type PolicySnapshot struct {
	ConfiguredLevels int
	FallbackHits     uint64
}

// SetDiagnosticsEnabled starts or stops counting fallbacks for this instance.
// Disabling diagnostics discards the counts.
func (m *Instance) SetDiagnosticsEnabled(enabled bool) {
	if m == nil {
		return
	}
	if enabled {
		m.fallbacks.CompareAndSwap(nil, new(atomic.Uint64))
	} else {
		m.fallbacks.Store(nil)
	}
}

// DiagnosticSnapshot returns zero values while diagnostics are disabled.
func (m *Instance) DiagnosticSnapshot() PolicySnapshot {
	if m == nil {
		return PolicySnapshot{}
	}
	if hits := m.fallbacks.Load(); hits != nil {
		return PolicySnapshot{ConfiguredLevels: len(m.levels), FallbackHits: hits.Load()}
	}
	return PolicySnapshot{}
}

// New creates new Policy manager instance.
func New(ctx context.Context, config *Config) (*Instance, error) {
	m := &Instance{
		levels: make(map[uint32]policy.Session, len(config.GetLevel())),
		system: config.GetSystem().ToCorePolicy(),
	}
	for level, p := range config.GetLevel() {
		if p != nil {
			m.levels[level] = p.ToCorePolicy()
		}
	}

	return m, nil
}

// Type implements common.HasType.
func (*Instance) Type() interface{} {
	return policy.ManagerType()
}

// LevelSnapshot returns the effective session and whether the level was
// configured. Inspecting a missing level does not count as a fallback.
func (m *Instance) LevelSnapshot(level uint32) (policy.Session, bool) {
	if m != nil {
		if p, ok := m.levels[level]; ok {
			return p, true
		}
	}
	return policy.SessionDefault(), false
}

// ForLevel implements policy.Manager.
func (m *Instance) ForLevel(level uint32) policy.Session {
	p, configured := m.LevelSnapshot(level)
	if !configured && m != nil {
		if hits := m.fallbacks.Load(); hits != nil {
			hits.Add(1)
		}
	}
	return p
}

// ForSystem implements policy.Manager.
func (m *Instance) ForSystem() policy.System {
	if m == nil {
		return policy.System{}
	}
	return m.system
}

// Start implements common.Runnable.Start().
func (m *Instance) Start() error {
	return nil
}

// Close implements common.Closable.Close().
func (m *Instance) Close() error {
	return nil
}

func init() {
	common.Must(common.RegisterConfig((*Config)(nil), func(ctx context.Context, config interface{}) (interface{}, error) {
		return New(ctx, config.(*Config))
	}))
}
