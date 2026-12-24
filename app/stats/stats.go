package stats

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/features/stats"
)

// Manager is an implementation of stats.Manager.
type Manager struct {
	access      sync.RWMutex
	counters    map[string]*Counter
	onlineMaps  map[string]*OnlineMap
	channels    map[string]*Channel
	running     bool
	diagnostics *channelDiagnostics
}

// StatsSnapshot contains registry sizes and delivery failures, never names,
// addresses, counter values or message contents.
type StatsSnapshot struct {
	Counters, OnlineMaps, OnlineEntries, Channels int
	// Count a publication once if rejected, sent without listeners, or if
	// one or more deliveries were abandoned.
	DroppedChannelEvents uint64
}

// Shared by the manager's channels so retiring a channel preserves its drops
// without keeping the registry alive.
type channelDiagnostics struct {
	dropped atomic.Pointer[atomic.Uint64]
}

// SetDiagnosticsEnabled enables per-manager diagnostics. Disabling discards
// the accumulated drops, including those from previously removed channels.
func (m *Manager) SetDiagnosticsEnabled(enabled bool) {
	if m == nil || m.diagnostics == nil {
		return
	}
	if enabled {
		m.diagnostics.dropped.CompareAndSwap(nil, new(atomic.Uint64))
	} else {
		m.diagnostics.dropped.Store(nil)
	}
}

// DiagnosticSnapshot returns zero values while disabled. Entry counts are
// sampled independently per online map, without inspecting any keys.
func (m *Manager) DiagnosticSnapshot() (s StatsSnapshot) {
	if m == nil || m.diagnostics == nil {
		return
	}
	drops := m.diagnostics.dropped.Load()
	if drops == nil {
		return s
	}
	m.access.RLock()
	defer m.access.RUnlock()
	s.Counters = len(m.counters)
	s.OnlineMaps = len(m.onlineMaps)
	s.Channels = len(m.channels)
	for _, om := range m.onlineMaps {
		s.OnlineEntries += om.Count()
	}
	s.DroppedChannelEvents = drops.Load()
	return s
}

// NewManager creates an instance of Statistics Manager.
func NewManager(ctx context.Context, config *Config) (*Manager, error) {
	m := &Manager{
		counters:    make(map[string]*Counter),
		onlineMaps:  make(map[string]*OnlineMap),
		channels:    make(map[string]*Channel),
		diagnostics: new(channelDiagnostics),
	}

	return m, nil
}

// NewManager initializes the registries once. Close removes entries but
// leaves the registries available for subsequent registration and restart.
func (m *Manager) checkInitialized() error {
	if m == nil || m.counters == nil || m.onlineMaps == nil || m.channels == nil {
		return errors.New("uninitialized stats manager")
	}
	return nil
}

// Type implements common.HasType.
func (*Manager) Type() interface{} {
	return stats.ManagerType()
}

// RegisterCounter implements stats.Manager.
func (m *Manager) RegisterCounter(name string) (stats.Counter, error) {
	if err := m.checkInitialized(); err != nil {
		return nil, err
	}
	m.access.Lock()
	defer m.access.Unlock()

	if _, found := m.counters[name]; found {
		return nil, errors.New("Counter ", name, " already registered.")
	}
	errors.LogDebug(context.Background(), "create new counter ", name)
	c := new(Counter)
	m.counters[name] = c
	return c, nil
}

// GetOrRegisterCounter implements stats.Manager.
func (m *Manager) GetOrRegisterCounter(name string) (stats.Counter, error) {
	if err := m.checkInitialized(); err != nil {
		return nil, err
	}
	m.access.Lock()
	defer m.access.Unlock()

	if c, found := m.counters[name]; found {
		return c, nil
	}
	errors.LogDebug(context.Background(), "create new counter ", name)
	c := new(Counter)
	m.counters[name] = c
	return c, nil
}

// UnregisterCounter implements stats.Manager.
func (m *Manager) UnregisterCounter(name string) error {
	if m == nil {
		return nil
	}
	m.access.Lock()
	defer m.access.Unlock()

	if _, found := m.counters[name]; found {
		errors.LogDebug(context.Background(), "remove counter ", name)
		delete(m.counters, name)
	}
	return nil
}

// GetCounter implements stats.Manager.
func (m *Manager) GetCounter(name string) stats.Counter {
	if m == nil {
		return nil
	}
	m.access.RLock()
	defer m.access.RUnlock()

	if c, found := m.counters[name]; found {
		return c
	}
	return nil
}

// SnapshotCounter pins the registration through the read or atomic reset.
// A missing name is never registered as a side effect.
func (m *Manager) SnapshotCounter(name string, reset bool) (int64, bool) {
	if m == nil {
		return 0, false
	}
	m.access.RLock()
	defer m.access.RUnlock()

	c := m.counters[name]
	if c == nil {
		return 0, false
	}
	if reset {
		return c.Set(0), true
	}
	return c.Value(), true
}

// VisitCounters calls visitor function on all managed counters.
func (m *Manager) VisitCounters(visitor func(string, stats.Counter) bool) {
	if m == nil || visitor == nil {
		return
	}
	m.access.RLock()
	defer m.access.RUnlock()

	for name, c := range m.counters {
		if !visitor(name, c) {
			break
		}
	}
}

// RegisterOnlineMap implements stats.Manager.
func (m *Manager) RegisterOnlineMap(name string) (stats.OnlineMap, error) {
	if err := m.checkInitialized(); err != nil {
		return nil, err
	}
	m.access.Lock()
	defer m.access.Unlock()

	if _, found := m.onlineMaps[name]; found {
		return nil, errors.New("OnlineMap ", name, " already registered.")
	}
	errors.LogDebug(context.Background(), "create new OnlineMap ", name)
	om := NewOnlineMap()
	m.onlineMaps[name] = om
	return om, nil
}

// GetOrRegisterOnlineMap implements stats.Manager.
func (m *Manager) GetOrRegisterOnlineMap(name string) (stats.OnlineMap, error) {
	if err := m.checkInitialized(); err != nil {
		return nil, err
	}
	m.access.Lock()
	defer m.access.Unlock()

	if om, found := m.onlineMaps[name]; found {
		return om, nil
	}
	errors.LogDebug(context.Background(), "create new OnlineMap ", name)
	om := NewOnlineMap()
	m.onlineMaps[name] = om
	return om, nil
}

// UnregisterOnlineMap implements stats.Manager.
func (m *Manager) UnregisterOnlineMap(name string) error {
	if m == nil {
		return nil
	}
	m.access.Lock()
	defer m.access.Unlock()

	if _, found := m.onlineMaps[name]; found {
		errors.LogDebug(context.Background(), "remove OnlineMap ", name)
		delete(m.onlineMaps, name)
	}
	return nil
}

// GetOnlineMap implements stats.Manager.
func (m *Manager) GetOnlineMap(name string) stats.OnlineMap {
	if m == nil {
		return nil
	}
	m.access.RLock()
	defer m.access.RUnlock()

	if om, found := m.onlineMaps[name]; found {
		return om
	}
	return nil
}

// VisitOnlineMaps calls visitor function on all managed online maps.
// The visitor runs under a read lock; it must not call RegisterOnlineMap or UnregisterOnlineMap (would deadlock).
func (m *Manager) VisitOnlineMaps(visitor func(string, stats.OnlineMap) bool) {
	if m == nil || visitor == nil {
		return
	}
	m.access.RLock()
	defer m.access.RUnlock()
	for name, om := range m.onlineMaps {
		if !visitor(name, om) {
			break
		}
	}
}

// RegisterChannel implements stats.Manager.
func (m *Manager) RegisterChannel(name string) (stats.Channel, error) {
	if err := m.checkInitialized(); err != nil {
		return nil, err
	}
	m.access.Lock()
	defer m.access.Unlock()

	if _, found := m.channels[name]; found {
		return nil, errors.New("Channel ", name, " already registered.")
	}
	return m.registerChannelLocked(name)
}

// GetOrRegisterChannel implements stats.Manager.
func (m *Manager) GetOrRegisterChannel(name string) (stats.Channel, error) {
	if err := m.checkInitialized(); err != nil {
		return nil, err
	}
	m.access.Lock()
	defer m.access.Unlock()

	if c, found := m.channels[name]; found {
		return c, nil
	}
	return m.registerChannelLocked(name)
}

func (m *Manager) registerChannelLocked(name string) (stats.Channel, error) {
	errors.LogDebug(context.Background(), "create new channel ", name)
	c := NewChannel(&ChannelConfig{BufferSize: 64, Blocking: false})
	c.diagnostics = m.diagnostics
	if m.running {
		// Start before publishing so no goroutine can observe an unstarted channel.
		if err := c.Start(); err != nil {
			return nil, err
		}
	}
	m.channels[name] = c
	return c, nil
}

// UnregisterChannel implements stats.Manager.
func (m *Manager) UnregisterChannel(name string) error {
	if m == nil {
		return nil
	}
	m.access.Lock()
	defer m.access.Unlock()

	if c, found := m.channels[name]; found {
		errors.LogDebug(context.Background(), "remove channel ", name)
		delete(m.channels, name)
		return c.close(true)
	}
	return nil
}

// GetChannel implements stats.Manager.
func (m *Manager) GetChannel(name string) stats.Channel {
	if m == nil {
		return nil
	}
	m.access.RLock()
	defer m.access.RUnlock()

	if c, found := m.channels[name]; found {
		return c
	}
	return nil
}

// GetAllOnlineUsers implements stats.Manager.
func (m *Manager) GetAllOnlineUsers() []string {
	if m == nil {
		return nil
	}
	m.access.RLock()
	defer m.access.RUnlock()

	usersOnline := make([]string, 0, len(m.onlineMaps))
	for user, om := range m.onlineMaps {
		if om.Count() > 0 {
			usersOnline = append(usersOnline, user)
		}
	}

	return usersOnline
}

// Start implements common.Runnable.
func (m *Manager) Start() error {
	if err := m.checkInitialized(); err != nil {
		return err
	}
	m.access.Lock()
	defer m.access.Unlock()
	m.running = true
	errs := []error{}
	for _, channel := range m.channels {
		if err := channel.Start(); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) != 0 {
		return errors.Combine(errs...)
	}
	return nil
}

// Close implement common.Closable.
func (m *Manager) Close() error {
	if m == nil {
		return nil
	}
	m.access.Lock()
	defer m.access.Unlock()
	m.running = false
	for name := range m.onlineMaps {
		errors.LogDebug(context.Background(), "remove OnlineMap ", name)
		delete(m.onlineMaps, name)
	}
	errs := []error{}
	for name, channel := range m.channels {
		errors.LogDebug(context.Background(), "remove channel ", name)
		delete(m.channels, name)
		if err := channel.close(true); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) != 0 {
		return errors.Combine(errs...)
	}
	return nil
}

func init() {
	common.Must(common.RegisterConfig((*Config)(nil), func(ctx context.Context, config interface{}) (interface{}, error) {
		return NewManager(ctx, config.(*Config))
	}))
}
