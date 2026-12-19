package core

import (
	"context"
	stderrors "errors"
	"reflect"
	"sync"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/platform"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/features"
	"github.com/xtls/xray-core/features/dns"
	"github.com/xtls/xray-core/features/dns/localdns"
	"github.com/xtls/xray-core/features/inbound"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/features/stats"
	"github.com/xtls/xray-core/transport/internet"
)

// Server is an instance of Xray. At any time, there must be at most one Server instance running.
type Server interface {
	common.Runnable
}

// ServerType returns the type of the server.
func ServerType() interface{} {
	return (*Instance)(nil)
}

type resolution struct {
	deps     []reflect.Type
	callback interface{}
}

func (r *resolution) callbackResolution(allFeatures []features.Feature) error {
	callback := reflect.ValueOf(r.callback)
	var input []reflect.Value
	callbackType := callback.Type()
	for i := 0; i < callbackType.NumIn(); i++ {
		pt := callbackType.In(i)
		for _, f := range allFeatures {
			if reflect.TypeOf(f).AssignableTo(pt) {
				input = append(input, reflect.ValueOf(f))
				break
			}
		}
	}

	if len(input) != callbackType.NumIn() {
		return errors.New("功能与依赖参数类型不匹配")
	}

	var err error
	ret := callback.Call(input)
	errInterface := reflect.TypeOf((*error)(nil)).Elem()
	for i := len(ret) - 1; i >= 0; i-- {
		if ret[i].Type() == errInterface {
			v := ret[i].Interface()
			if v != nil {
				err = v.(error)
			}
			break
		}
	}

	return err
}

// Instance combines all Xray features.
type Instance struct {
	// lifecycle serializes Start and Close. mu protects the append-only registry,
	// pending callbacks and state. Never run lifecycle hooks or callbacks under mu.
	lifecycle                  sync.Mutex
	mu                         sync.RWMutex
	liveStarts                 sync.WaitGroup
	features                   []features.Feature
	featuresByType             map[reflect.Type]features.Feature
	pendingResolutions         []resolution
	pendingOptionalResolutions []resolution
	running                    bool
	closed                     bool

	ctx context.Context
}

// FeatureSummary is a point-in-time view of registration, without feature identities.
type FeatureSummary struct {
	Registered, PendingRequired, PendingOptional int
	Running, Closed                              bool
}

// FeatureSummary reports registration and lifecycle state without invoking features.
func (s *Instance) FeatureSummary() FeatureSummary {
	if s == nil {
		return FeatureSummary{}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return FeatureSummary{
		Registered:      len(s.features),
		PendingRequired: len(s.pendingResolutions),
		PendingOptional: len(s.pendingOptionalResolutions),
		Running:         s.running,
		Closed:          s.closed,
	}
}

func (s *Instance) IsRunning() bool {
	return s.FeatureSummary().Running
}

func AddInboundHandler(server *Instance, config *InboundHandlerConfig) error {
	inboundManager, ok := server.GetFeature(inbound.ManagerType()).(inbound.Manager)
	if !ok || config == nil {
		return errors.New("缺少入站管理器或配置")
	}
	rawHandler, err := CreateObject(server, config)
	if err != nil {
		return err
	}
	handler, ok := rawHandler.(inbound.Handler)
	if !ok {
		return errors.New("not an InboundHandler")
	}
	if err := inboundManager.AddHandler(server.ctx, handler); err != nil {
		return err
	}
	return nil
}

func addInboundHandlers(server *Instance, configs []*InboundHandlerConfig) error {
	for _, inboundConfig := range configs {
		if err := AddInboundHandler(server, inboundConfig); err != nil {
			return err
		}
	}

	return nil
}

func AddOutboundHandler(server *Instance, config *OutboundHandlerConfig) error {
	outboundManager, ok := server.GetFeature(outbound.ManagerType()).(outbound.Manager)
	if !ok || config == nil {
		return errors.New("缺少出站管理器或配置")
	}
	rawHandler, err := CreateObject(server, config)
	if err != nil {
		return err
	}
	handler, ok := rawHandler.(outbound.Handler)
	if !ok {
		return errors.New("not an OutboundHandler")
	}
	if err := outboundManager.AddHandler(server.ctx, handler); err != nil {
		return err
	}
	return nil
}

func addOutboundHandlers(server *Instance, configs []*OutboundHandlerConfig) error {
	for _, outboundConfig := range configs {
		if err := AddOutboundHandler(server, outboundConfig); err != nil {
			return err
		}
	}

	return nil
}

// RequireFeatures is a helper function to require features from Instance in context.
// See Instance.RequireFeatures for more information.
func RequireFeatures(ctx context.Context, callback interface{}) error {
	v := MustFromContext(ctx)
	return v.RequireFeatures(callback, false)
}

// OptionalFeatures is a helper function to aquire features from Instance in context.
// See Instance.RequireFeatures for more information.
func OptionalFeatures(ctx context.Context, callback interface{}) error {
	v := MustFromContext(ctx)
	return v.RequireFeatures(callback, true)
}

// New returns a new Xray instance based on given configuration.
// The instance is not started at this point.
// To ensure Xray instance works properly, the config must contain one Dispatcher, one InboundHandlerManager and one OutboundHandlerManager. Other features are optional.
func New(config *Config) (*Instance, error) {
	return NewWithContext(context.Background(), config)
}

func NewWithContext(ctx context.Context, config *Config) (*Instance, error) {
	server := &Instance{ctx: ctx}
	if err := initInstanceWithConfig(config, server); err != nil {
		return nil, err
	}
	return server, nil
}

func initInstanceWithConfig(config *Config, server *Instance) (err error) {
	// Some features (notably the logger) acquire resources during construction.
	defer func() {
		if err != nil {
			if closeErr := server.Close(); closeErr != nil {
				err = stderrors.Join(err, closeErr)
			}
		}
	}()
	if config == nil || server.ctx == nil {
		return errors.New("缺少实例配置或上下文")
	}
	if err := platform.ReloadEnvSettings(); err != nil {
		return errors.New("failed to reload environment settings").Base(err)
	}
	server.ctx = context.WithValue(server.ctx, "cone",
		platform.NewEnvFlag(platform.UseCone).GetValue(func() string { return "" }) != "true")

	for _, appSettings := range config.App {
		if appSettings == nil {
			return errors.New("应用配置为空")
		}
		settings, err := appSettings.GetInstance()
		if err != nil {
			return err
		}
		obj, err := CreateObject(server, settings)
		if err != nil {
			return err
		}
		if feature, ok := obj.(features.Feature); ok {
			if err := server.AddFeature(feature); err != nil {
				return err
			}
		}
	}

	essentialFeatures := []struct {
		Type     interface{}
		Instance features.Feature
	}{
		{dns.ClientType(), localdns.New()},
		{policy.ManagerType(), policy.DefaultManager{}},
		{routing.RouterType(), routing.DefaultRouter{}},
		{stats.ManagerType(), stats.NoopManager{}},
	}

	for _, f := range essentialFeatures {
		if server.GetFeature(f.Type) == nil {
			if err := server.AddFeature(f.Instance); err != nil {
				return err
			}
		}
	}

	internet.InitSystemDialer(
		server.GetFeature(dns.ClientType()).(dns.Client),
		func() outbound.Manager {
			obm, _ := server.GetFeature(outbound.ManagerType()).(outbound.Manager)
			return obm
		}(),
	)

	if server.FeatureSummary().PendingRequired != 0 {
		return errors.New("not all dependencies are resolved.")
	}

	if err := addInboundHandlers(server, config.Inbound); err != nil {
		return err
	}

	if err := addOutboundHandlers(server, config.Outbound); err != nil {
		return err
	}
	return nil
}

// Type implements common.HasType.
func (s *Instance) Type() interface{} {
	return ServerType()
}

// Close shuts down registered features in registration order.
func (s *Instance) Close() error {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()
	return s.closeFeatures()
}

// closeFeatures runs with lifecycle held, including on failed startup.
func (s *Instance) closeFeatures() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.running, s.closed = false, true
	registered := s.features
	s.mu.Unlock()

	// Once closed, no more live registrations can begin or publish.
	s.liveStarts.Wait()
	var errs []interface{}
	for _, f := range registered {
		if err := f.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return errors.New("failed to close all features").Base(errors.New(serial.Concat(errs...)))
	}
	return nil
}

func (r resolution) ready(registered map[reflect.Type]features.Feature) bool {
	for _, d := range r.deps {
		if registered[d] == nil {
			return false
		}
	}
	return true
}

// RequireFeatures registers a callback, which will be called when all dependent features are registered.
// The callback must be a func(). All its parameters must be features.Feature.
func (s *Instance) RequireFeatures(callback interface{}, optional bool) error {
	callbackType := reflect.TypeOf(callback)
	if callbackType == nil || callbackType.Kind() != reflect.Func || reflect.ValueOf(callback).IsNil() {
		return errors.New("无效的功能回调")
	}
	r := resolution{callback: callback}
	for i := 0; i < callbackType.NumIn(); i++ {
		r.deps = append(r.deps, reflect.PtrTo(callbackType.In(i)))
	}

	s.mu.Lock()
	registered := s.features
	if r.ready(s.featuresByType) {
		s.mu.Unlock()
		return r.callbackResolution(registered)
	}
	if optional {
		s.pendingOptionalResolutions = append(s.pendingOptionalResolutions, r)
	} else {
		s.pendingResolutions = append(s.pendingResolutions, r)
	}
	s.mu.Unlock()
	return nil
}

// AddFeature registers a feature into the current Instance. Live additions
// become visible only after Start succeeds.
func (s *Instance) AddFeature(feature features.Feature) error {
	v := reflect.ValueOf(feature)
	if feature == nil || (v.Kind() == reflect.Pointer && v.IsNil()) {
		return errors.New("功能实例为空")
	}
	// Type may consult the instance. Cache the first registration for each key.
	key := reflect.TypeOf(feature.Type())
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errors.New("实例已关闭")
	}
	if s.running {
		s.liveStarts.Add(1)
		s.mu.Unlock()
		err := feature.Start()
		s.mu.Lock()
		if err != nil || s.closed {
			s.mu.Unlock()
			if err == nil {
				err = errors.New("实例已关闭")
			}
			closeErr := feature.Close()
			s.liveStarts.Done()
			if closeErr != nil {
				return stderrors.Join(err, closeErr)
			}
			return err
		}
		s.liveStarts.Done()
	}

	if s.featuresByType == nil {
		s.featuresByType = make(map[reflect.Type]features.Feature)
	}
	if s.featuresByType[key] == nil {
		s.featuresByType[key] = feature
	}
	s.features = append(s.features, feature)
	registered := s.features
	var available []resolution
	collect := func(queue []resolution) []resolution {
		var pending []resolution
		for _, r := range queue {
			if r.ready(s.featuresByType) {
				available = append(available, r)
			} else {
				pending = append(pending, r)
			}
		}
		return pending
	}
	s.pendingResolutions = collect(s.pendingResolutions)
	s.pendingOptionalResolutions = collect(s.pendingOptionalResolutions)
	s.mu.Unlock()

	var firstErr error
	for _, r := range available {
		if err := r.callbackResolution(registered); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// GetFeature returns a feature of the given type, or nil if such feature is not registered.
func (s *Instance) GetFeature(featureType interface{}) features.Feature {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.featuresByType[reflect.TypeOf(featureType)]
}

// Start starts the Xray instance, including all registered features.
// A Xray instance can be started only once. Upon closing, the instance is not guaranteed to start again.
//
// xray:api:stable
func (s *Instance) Start() error {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()

	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return nil
	}
	s.closed = false
	// Include features registered while an earlier Start hook was running.
	for i := 0; i < len(s.features); i++ {
		f := s.features[i]
		s.mu.Unlock()
		if err := f.Start(); err != nil {
			if closeErr := s.closeFeatures(); closeErr != nil {
				return stderrors.Join(err, closeErr)
			}
			return err
		}
		s.mu.Lock()
	}
	s.running = true
	s.mu.Unlock()
	errors.LogWarning(s.ctx, "Xray ", Version(), " started")
	return nil
}
