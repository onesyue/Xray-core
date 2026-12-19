package inbound

import (
	"context"
	"sync"

	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/inbound"
)

// Manager manages all inbound handlers.
type Manager struct {
	// lifecycle serializes writers. Take access as well when publishing
	// changes, but leave lookups available to handler callbacks.
	lifecycle        sync.Mutex
	access           sync.RWMutex
	untaggedHandlers []inbound.Handler
	taggedHandlers   map[string]inbound.Handler
	retiredHandlers  map[string]inbound.Handler
	running          bool
}

// New returns a new Manager for inbound handlers.
func New(ctx context.Context, config *proxyman.InboundConfig) (*Manager, error) {
	m := &Manager{
		taggedHandlers:  make(map[string]inbound.Handler),
		retiredHandlers: make(map[string]inbound.Handler),
	}
	return m, nil
}

// Type implements common.HasType.
func (*Manager) Type() interface{} {
	return inbound.ManagerType()
}

// AddHandler implements inbound.Manager.
func (m *Manager) AddHandler(ctx context.Context, handler inbound.Handler) error {
	if handler == nil {
		return errors.New("处理器不能为空")
	}
	m.lifecycle.Lock()
	defer m.lifecycle.Unlock()

	tag := handler.Tag()
	if len(tag) > 0 {
		if _, found := m.taggedHandlers[tag]; found {
			return errors.New("existing tag found: " + tag)
		}
		if _, found := m.retiredHandlers[tag]; found {
			return errors.New("retired tag found: " + tag)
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
	if tag != "" {
		m.taggedHandlers[tag] = handler
	} else {
		m.untaggedHandlers = append(m.untaggedHandlers, handler)
	}
	return nil
}

// GetHandler implements inbound.Manager.
func (m *Manager) GetHandler(ctx context.Context, tag string) (inbound.Handler, error) {
	m.access.RLock()
	defer m.access.RUnlock()

	handler, found := m.taggedHandlers[tag]
	if !found {
		return nil, errors.New("handler not found: ", tag)
	}
	return handler, nil
}

// RemoveHandler implements inbound.Manager.
func (m *Manager) RemoveHandler(ctx context.Context, tag string) error {
	if tag == "" {
		return common.ErrNoClue
	}

	m.lifecycle.Lock()
	defer m.lifecycle.Unlock()

	handler := m.taggedHandlers[tag]
	if handler == nil {
		handler = m.retiredHandlers[tag]
	}
	if handler == nil {
		return common.ErrNoClue
	}
	m.access.Lock()
	delete(m.taggedHandlers, tag)
	delete(m.retiredHandlers, tag)
	m.access.Unlock()

	if err := handler.Close(); err != nil {
		errors.LogWarningInner(ctx, err, "failed to close handler ", tag)
	}
	return nil
}

// StopAccepting removes a tagged handler from lookup and closes only its
// listener. The manager retains ownership so final Close releases protocol
// state after already accepted sessions drain.
func (m *Manager) StopAccepting(ctx context.Context, tag string) error {
	if tag == "" {
		return common.ErrNoClue
	}

	m.lifecycle.Lock()
	defer m.lifecycle.Unlock()
	if _, found := m.retiredHandlers[tag]; found {
		return nil
	}
	handler, found := m.taggedHandlers[tag]
	if !found {
		return common.ErrNoClue
	}
	draining, ok := handler.(inbound.DrainingHandler)
	if !ok {
		return errors.New("handler does not support listener drain: ", tag)
	}
	if err := draining.StopAccepting(); err != nil {
		return errors.New("failed to stop accepting on handler ", tag).Base(err)
	}
	m.access.Lock()
	defer m.access.Unlock()
	delete(m.taggedHandlers, tag)
	if m.retiredHandlers == nil {
		m.retiredHandlers = make(map[string]inbound.Handler)
	}
	m.retiredHandlers[tag] = handler
	return nil
}

// ListHandlers implements inbound.Manager.
func (m *Manager) ListHandlers(ctx context.Context) []inbound.Handler {
	m.access.RLock()
	defer m.access.RUnlock()

	response := make([]inbound.Handler, len(m.untaggedHandlers))
	copy(response, m.untaggedHandlers)

	for _, v := range m.taggedHandlers {
		response = append(response, v)
	}

	return response
}

// Start implements common.Runnable.
func (m *Manager) Start() error {
	m.lifecycle.Lock()
	defer m.lifecycle.Unlock()

	for _, handler := range m.taggedHandlers {
		if err := handler.Start(); err != nil {
			return err
		}
	}

	for _, handler := range m.untaggedHandlers {
		if err := handler.Start(); err != nil {
			return err
		}
	}
	m.running = true
	return nil
}

// Close implements common.Closable.
func (m *Manager) Close() error {
	m.lifecycle.Lock()
	defer m.lifecycle.Unlock()

	m.running = false
	m.access.Lock()
	tagged, retired, untagged := m.taggedHandlers, m.retiredHandlers, m.untaggedHandlers
	m.taggedHandlers = make(map[string]inbound.Handler)
	m.retiredHandlers = make(map[string]inbound.Handler)
	m.untaggedHandlers = nil
	m.access.Unlock()

	var errs []interface{}
	for _, handler := range tagged {
		if err := handler.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	for _, handler := range untagged {
		if err := handler.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	for _, handler := range retired {
		if err := handler.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		return errors.New("failed to close all handlers").Base(errors.New(serial.Concat(errs...)))
	}

	return nil
}

// NewHandler creates a new inbound.Handler based on the given config.
func NewHandler(ctx context.Context, config *core.InboundHandlerConfig) (inbound.Handler, error) {
	if config == nil || config.ReceiverSettings == nil || config.ProxySettings == nil {
		return nil, errors.New("入站配置缺少接收或代理设置")
	}
	rawReceiverSettings, err := config.ReceiverSettings.GetInstance()
	if err != nil {
		return nil, err
	}
	proxySettings, err := config.ProxySettings.GetInstance()
	if err != nil {
		return nil, err
	}
	tag := config.Tag

	receiverSettings, ok := rawReceiverSettings.(*proxyman.ReceiverConfig)
	if !ok {
		return nil, errors.New("not a ReceiverConfig")
	}

	streamSettings := receiverSettings.StreamSettings
	if streamSettings != nil && streamSettings.SocketSettings != nil {
		ctx = session.ContextWithSockopt(ctx, &session.Sockopt{
			Mark: streamSettings.SocketSettings.Mark,
		})
	}
	if streamSettings != nil && (streamSettings.ProtocolName == "splithttp" || streamSettings.ProtocolName == "masque") {
		ctx = session.ContextWithAllowedNetwork(ctx, net.Network_UDP)
	}

	return NewAlwaysOnInboundHandler(ctx, tag, receiverSettings, proxySettings)
}

func init() {
	common.Must(common.RegisterConfig((*proxyman.InboundConfig)(nil), func(ctx context.Context, config interface{}) (interface{}, error) {
		return New(ctx, config.(*proxyman.InboundConfig))
	}))
	common.Must(common.RegisterConfig((*core.InboundHandlerConfig)(nil), func(ctx context.Context, config interface{}) (interface{}, error) {
		return NewHandler(ctx, config.(*core.InboundHandlerConfig))
	}))
}
