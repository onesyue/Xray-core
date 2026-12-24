package inbound

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/app/proxyman/internal/handlers"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/inbound"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
)

// DiagnosticSnapshot contains totals for all inbound workers sharing a context.
// Counts are sampled independently. ProcessErrors counts protocol failures,
// including any dispatch errors propagated by the protocol.
type DiagnosticSnapshot struct {
	WorkerStarts, WorkerStartErrors uint64
	WorkerStops, WorkerStopErrors   uint64
	DispatchErrors, ProcessErrors   uint64
	HysteriaBindings                uint64
}

type diagnosticsKey struct{}

type diagnostics struct {
	starts, startErrors           atomic.Uint64
	stops, stopErrors             atomic.Uint64
	dispatchErrors, processErrors atomic.Uint64
	hysteriaBindings              atomic.Uint64
}

// WithDiagnostics enables aggregate counters for handlers created with the
// returned context (e.g. via core.NewWithContext). Each call is independent.
func WithDiagnostics(ctx context.Context) (context.Context, func() DiagnosticSnapshot) {
	d := new(diagnostics)
	return context.WithValue(nonNilContext(ctx), diagnosticsKey{}, d), func() DiagnosticSnapshot {
		return DiagnosticSnapshot{
			WorkerStarts: d.starts.Load(), WorkerStartErrors: d.startErrors.Load(),
			WorkerStops: d.stops.Load(), WorkerStopErrors: d.stopErrors.Load(),
			DispatchErrors: d.dispatchErrors.Load(), ProcessErrors: d.processErrors.Load(),
			HysteriaBindings: d.hysteriaBindings.Load(),
		}
	}
}

func nonNilContext(ctx context.Context) context.Context {
	if handlers.IsNil(ctx) {
		return context.Background()
	}
	return ctx
}

func diagnosticsFromContext(ctx context.Context) *diagnostics {
	d, _ := nonNilContext(ctx).Value(diagnosticsKey{}).(*diagnostics)
	return d
}

// Wrap the shared dispatcher once, and only when diagnostics are enabled.
type diagnosticDispatcher struct {
	routing.Dispatcher
	counters *diagnostics
}

func withDiagnosticDispatcher(ctx context.Context, dispatcher routing.Dispatcher) routing.Dispatcher {
	if d := diagnosticsFromContext(ctx); d != nil {
		return &diagnosticDispatcher{Dispatcher: dispatcher, counters: d}
	}
	return dispatcher
}

func (d *diagnosticDispatcher) Dispatch(ctx context.Context, dest net.Destination) (*transport.Link, error) {
	link, err := d.Dispatcher.Dispatch(ctx, dest)
	if err != nil {
		d.counters.dispatchErrors.Add(1)
	}
	return link, err
}

func (d *diagnosticDispatcher) DispatchLink(ctx context.Context, dest net.Destination, link *transport.Link) error {
	err := d.Dispatcher.DispatchLink(ctx, dest, link)
	if err != nil {
		d.counters.dispatchErrors.Add(1)
	}
	return err
}

// Manager manages all inbound handlers.
type Manager struct {
	// Serialize writers, but allow lookups from handler lifecycle callbacks.
	lifecycle        sync.Mutex
	access           sync.RWMutex
	untaggedHandlers []inbound.Handler
	taggedHandlers   map[string]inbound.Handler
	retiredHandlers  map[string]inbound.Handler
	state            proxyman.Lifecycle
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

// Snapshot classifies a candidate tag without invoking any handler.
func (m *Manager) Snapshot(tag string) proxyman.HandlerSnapshot {
	m.access.RLock()
	defer m.access.RUnlock()
	return handlers.Snapshot(m.state, tag, m.taggedHandlers, m.retiredHandlers, m.untaggedHandlers)
}

func (m *Manager) setState(state proxyman.Lifecycle) {
	m.access.Lock()
	m.state = state
	m.access.Unlock()
}

// AddHandler implements inbound.Manager.
func (m *Manager) AddHandler(ctx context.Context, handler inbound.Handler) error {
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
		if _, found := m.taggedHandlers[tag]; found {
			return errors.New("处理器标签已存在")
		}
		if _, found := m.retiredHandlers[tag]; found {
			return errors.New("处理器标签正在排空")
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
		if m.taggedHandlers == nil {
			m.taggedHandlers = make(map[string]inbound.Handler)
		}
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
	m.access.Lock()
	handler, found := m.taggedHandlers[tag]
	if found {
		delete(m.taggedHandlers, tag)
	} else {
		handler, found = m.retiredHandlers[tag]
		delete(m.retiredHandlers, tag)
	}
	m.access.Unlock()
	if !found {
		return common.ErrNoClue
	}
	if m.state != proxyman.Closed && m.state != proxyman.Failed {
		if err := handler.Close(); err != nil {
			errors.LogWarning(ctx, "关闭入站处理器失败")
		}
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
	for _, h := range m.taggedHandlers {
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
	var errs []interface{}
	for _, handler := range m.taggedHandlers {
		if err := handler.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	for _, handler := range m.untaggedHandlers {
		if err := handler.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	for _, handler := range m.retiredHandlers {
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
	if handlers.IsNil(ctx) || config == nil || config.ReceiverSettings == nil || config.ProxySettings == nil {
		return nil, errors.New("入站处理器配置不完整")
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
