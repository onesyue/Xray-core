package policy

import (
	"context"
	"maps"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/features/policy"
)

// Instance is an instance of Policy manager.
type Instance struct {
	levels map[uint32]policy.Session
	system policy.System
}

// New creates new Policy manager instance.
func New(ctx context.Context, config *Config) (*Instance, error) {
	// Resolve the configuration once. Callers may reuse their protobufs
	// after New returns without sharing mutable state with live sessions.
	m := &Instance{
		levels: make(map[uint32]policy.Session, len(config.GetLevel())),
		system: config.GetSystem().ToCorePolicy(),
	}
	for level, overrides := range config.GetLevel() {
		p := defaultPolicy()
		if overrides != nil {
			p.overrideWith(overrides)
		}
		m.levels[level] = p.ToCorePolicy()
	}
	return m, nil
}

// Snapshot describes the effective policies, including the fallback for
// unconfigured levels. Levels belongs to the caller.
type Snapshot struct {
	Default policy.Session
	Levels  map[uint32]policy.Session
	System  policy.System
}

// Snapshot returns a detached view safe to obtain during concurrent lookups.
func (m *Instance) Snapshot() Snapshot {
	return Snapshot{Default: policy.SessionDefault(), Levels: maps.Clone(m.levels), System: m.system}
}

// Type implements common.HasType.
func (*Instance) Type() interface{} {
	return policy.ManagerType()
}

// ForLevel implements policy.Manager.
func (m *Instance) ForLevel(level uint32) policy.Session {
	if p, ok := m.levels[level]; ok {
		return p
	}
	return policy.SessionDefault()
}

// ForSystem implements policy.Manager.
func (m *Instance) ForSystem() policy.System {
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
