package outbound

import (
	"context"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/outbound"
)

// Manager is to manage all outbound handlers.
type Manager struct {
	// lifecycle serializes writers. Take access as well when publishing
	// changes, but leave lookups available to handler callbacks.
	lifecycle        sync.Mutex
	access           sync.RWMutex
	defaultHandler   outbound.Handler
	taggedHandler    map[string]outbound.Handler
	untaggedHandlers []outbound.Handler
	running          bool
	tagsCache        sync.Map
}

// New creates a new Manager.
func New(ctx context.Context, config *proxyman.OutboundConfig) (*Manager, error) {
	m := &Manager{
		taggedHandler: make(map[string]outbound.Handler),
	}
	return m, nil
}

// Type implements common.HasType.
func (m *Manager) Type() interface{} {
	return outbound.ManagerType()
}

// Start implements core.Feature
func (m *Manager) Start() error {
	m.lifecycle.Lock()
	defer m.lifecycle.Unlock()

	for _, h := range m.taggedHandler {
		if err := h.Start(); err != nil {
			return err
		}
	}

	for _, h := range m.untaggedHandlers {
		if err := h.Start(); err != nil {
			return err
		}
	}

	m.running = true
	return nil
}

// Close implements core.Feature
func (m *Manager) Close() error {
	m.lifecycle.Lock()
	defer m.lifecycle.Unlock()

	m.running = false
	m.access.Lock()
	tagged, untagged := m.taggedHandler, m.untaggedHandlers
	m.taggedHandler = make(map[string]outbound.Handler)
	m.defaultHandler = nil
	m.tagsCache.Clear()
	m.untaggedHandlers = nil
	m.access.Unlock()

	var errs []error
	for _, h := range tagged {
		errs = append(errs, h.Close())
	}

	for _, h := range untagged {
		errs = append(errs, h.Close())
	}

	return errors.Combine(errs...)
}

// GetDefaultHandler implements outbound.Manager.
func (m *Manager) GetDefaultHandler() outbound.Handler {
	m.access.RLock()
	defer m.access.RUnlock()

	if m.defaultHandler == nil {
		return nil
	}
	return m.defaultHandler
}

// GetHandler implements outbound.Manager.
func (m *Manager) GetHandler(tag string) outbound.Handler {
	m.access.RLock()
	defer m.access.RUnlock()
	if handler, found := m.taggedHandler[tag]; found {
		return handler
	}
	return nil
}

// AddHandler implements outbound.Manager.
func (m *Manager) AddHandler(ctx context.Context, handler outbound.Handler) error {
	if handler == nil {
		return errors.New("处理器不能为空")
	}
	m.lifecycle.Lock()
	defer m.lifecycle.Unlock()

	tag := handler.Tag()
	if len(tag) > 0 {
		if _, found := m.taggedHandler[tag]; found {
			return errors.New("existing tag found: " + tag)
		}
	}
	if m.running {
		if err := handler.Start(); err != nil {
			if closeErr := handler.Close(); closeErr != nil {
				errors.LogWarningInner(ctx, closeErr, "清理启动失败的处理器时出错")
			}
			return err
		}
	}

	m.access.Lock()
	defer m.access.Unlock()
	if m.defaultHandler == nil {
		m.defaultHandler = handler
	}
	m.tagsCache.Clear()
	if tag != "" {
		m.taggedHandler[tag] = handler
	} else {
		m.untaggedHandlers = append(m.untaggedHandlers, handler)
	}
	return nil
}

// RemoveHandler implements outbound.Manager.
func (m *Manager) RemoveHandler(ctx context.Context, tag string) error {
	if tag == "" {
		return common.ErrNoClue
	}
	m.lifecycle.Lock()
	defer m.lifecycle.Unlock()

	handler := m.taggedHandler[tag]
	if handler == nil {
		return nil
	}
	isDefault := m.defaultHandler != nil && m.defaultHandler.Tag() == tag
	m.access.Lock()
	m.tagsCache.Clear()
	delete(m.taggedHandler, tag)
	if isDefault {
		m.defaultHandler = nil
	}
	m.access.Unlock()

	if err := handler.Close(); err != nil {
		errors.LogWarningInner(ctx, err, "failed to close handler ", tag)
	}
	return nil
}

// ListHandlers implements outbound.Manager.
func (m *Manager) ListHandlers(ctx context.Context) []outbound.Handler {
	m.access.RLock()
	defer m.access.RUnlock()

	response := make([]outbound.Handler, len(m.untaggedHandlers))
	copy(response, m.untaggedHandlers)

	for _, v := range m.taggedHandler {
		response = append(response, v)
	}

	return response
}

// Select implements outbound.HandlerSelector.
func (m *Manager) Select(selectors []string) []string {
	if len(selectors) == 0 {
		return []string{}
	}
	// Joined keys are unambiguous only if no selector contains the separator.
	cacheable := !slices.ContainsFunc(selectors, func(s string) bool { return strings.Contains(s, ",") })
	key := strings.Join(selectors, ",")
	m.access.RLock()
	defer m.access.RUnlock()
	if cacheable {
		if cache, ok := m.tagsCache.Load(key); ok {
			return slices.Clone(cache.([]string))
		}
	}

	tags := make([]string, 0, len(selectors))

	for tag := range m.taggedHandler {
		for _, selector := range selectors {
			if strings.HasPrefix(tag, selector) {
				tags = append(tags, tag)
				break
			}
		}
	}

	sort.Strings(tags)
	if cacheable {
		m.tagsCache.Store(key, slices.Clone(tags))
	}

	return tags
}

func init() {
	common.Must(common.RegisterConfig((*proxyman.OutboundConfig)(nil), func(ctx context.Context, config interface{}) (interface{}, error) {
		return New(ctx, config.(*proxyman.OutboundConfig))
	}))
	common.Must(common.RegisterConfig((*core.OutboundHandlerConfig)(nil), func(ctx context.Context, config interface{}) (interface{}, error) {
		return NewHandler(ctx, config.(*core.OutboundHandlerConfig))
	}))
}
