package outbound

import (
	"context"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/app/proxyman/internal/handlers"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/outbound"
)

// Manager is to manage all outbound handlers.
type Manager struct {
	// Serialize writers, but allow lookups from handler lifecycle callbacks.
	lifecycle        sync.Mutex
	access           sync.RWMutex
	defaultHandler   outbound.Handler
	defaultTag       string
	taggedHandler    map[string]outbound.Handler
	untaggedHandlers []outbound.Handler
	state            proxyman.Lifecycle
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

// Snapshot classifies a candidate tag without invoking any handler.
func (m *Manager) Snapshot(tag string) proxyman.HandlerSnapshot {
	m.access.RLock()
	defer m.access.RUnlock()
	return handlers.Snapshot(m.state, tag, m.taggedHandler, nil, m.untaggedHandlers)
}

func (m *Manager) setState(state proxyman.Lifecycle) {
	m.access.Lock()
	m.state = state
	m.access.Unlock()
}

// Start implements core.Feature
func (m *Manager) Start() error {
	m.lifecycle.Lock()
	defer m.lifecycle.Unlock()
	switch m.state {
	case proxyman.Running:
		return nil
	case proxyman.Closed, proxyman.Failed:
		return errors.New("处理器管理器已停止")
	}
	m.setState(proxyman.Starting)
	if err := m.startHandlers(); err != nil {
		closeErr := m.closeHandlers()
		m.setState(proxyman.Failed)
		return errors.Combine(err, closeErr)
	}
	m.setState(proxyman.Running)
	return nil
}

func (m *Manager) startHandlers() error {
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
	return nil
}

// Close implements common.Closable.
func (m *Manager) Close() error {
	m.lifecycle.Lock()
	defer m.lifecycle.Unlock()
	if m.state == proxyman.Closed || m.state == proxyman.Failed {
		return nil
	}
	m.setState(proxyman.Closing)
	err := m.closeHandlers()
	m.setState(proxyman.Closed)
	return err
}

func (m *Manager) closeHandlers() error {
	var errs []error
	for _, h := range m.taggedHandler {
		errs = append(errs, h.Close())
	}

	for _, h := range m.untaggedHandlers {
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
	if handlers.IsNil(handler) {
		return errors.New("处理器不能为空")
	}
	tag := handler.Tag()
	m.lifecycle.Lock()
	defer m.lifecycle.Unlock()
	if m.state == proxyman.Closed || m.state == proxyman.Failed {
		return errors.New("处理器管理器已停止")
	}
	if tag != "" {
		if _, found := m.taggedHandler[tag]; found {
			return errors.New("处理器标签已存在")
		}
	}
	if m.state == proxyman.Running {
		if err := handler.Start(); err != nil {
			return errors.Combine(err, handler.Close())
		}
	}

	m.access.Lock()
	defer m.access.Unlock()
	if tag != "" {
		if m.taggedHandler == nil {
			m.taggedHandler = make(map[string]outbound.Handler)
		}
		m.taggedHandler[tag] = handler
	} else {
		m.untaggedHandlers = append(m.untaggedHandlers, handler)
	}
	m.tagsCache.Clear()
	if m.defaultHandler == nil {
		m.defaultHandler = handler
		m.defaultTag = tag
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
	return m.remove(ctx, tag, nil)
}

// RemoveHandlerIfCurrent releases a registration only if the same handler
// pointer still owns it. A tag lookup followed by RemoveHandler can race with
// a replacement. Untagged handlers are identified solely by their pointer.
func (m *Manager) RemoveHandlerIfCurrent(ctx context.Context, expected outbound.Handler) error {
	if reflect.ValueOf(expected).Kind() != reflect.Pointer || handlers.IsNil(expected) {
		return common.ErrNoClue
	}
	tag := expected.Tag()
	m.lifecycle.Lock()
	defer m.lifecycle.Unlock()
	return m.remove(ctx, tag, expected)
}

// The caller holds lifecycle. A nil expected handler means remove by tag.
func (m *Manager) remove(ctx context.Context, tag string, expected outbound.Handler) error {
	handler := m.taggedHandler[tag]
	if tag == "" {
		i := slices.Index(m.untaggedHandlers, expected)
		if i < 0 {
			return nil
		}
		handler = expected
		m.access.Lock()
		m.untaggedHandlers = slices.Delete(m.untaggedHandlers, i, i+1)
	} else {
		if handler == nil || (expected != nil && handler != expected) {
			return nil
		}
		m.access.Lock()
		delete(m.taggedHandler, tag)
		m.tagsCache.Clear()
	}
	if m.defaultTag == tag && (tag != "" || m.defaultHandler == expected) {
		m.defaultHandler = nil
		m.defaultTag = ""
	}
	m.access.Unlock()
	if m.state != proxyman.Closed && m.state != proxyman.Failed {
		if err := handler.Close(); err != nil {
			errors.LogWarning(ctx, "关闭出站处理器失败")
		}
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
	key := strings.Join(selectors, ",")
	m.access.RLock()
	defer m.access.RUnlock()

	// A comma inside a selector would alias a different selector list.
	cacheable := len(selectors) > 0 && strings.Count(key, ",") == len(selectors)-1
	if cacheable {
		if cached, ok := m.tagsCache.Load(key); ok {
			return slices.Clone(cached.([]string))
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
