package commander

import (
	"context"
	"net"
	"strings"
	"sync"

	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/signal/done"
	core "github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/transport/internet"
	"google.golang.org/grpc"
)

// Commander is a Xray feature that provides gRPC methods to external clients.
type Commander struct {
	sync.Mutex            // serializes Start and Close
	access     sync.Mutex // protects snapshot fields across external callbacks
	serveDone  <-chan struct{}
	server     *grpc.Server
	handler    *Outbound
	state      proxyman.Lifecycle
	services   []Service
	ohm        outbound.Manager
	tag        string
	listen     string
}

// NewCommander creates a new Commander based on the given config.
func NewCommander(ctx context.Context, config *Config) (*Commander, error) {
	if config == nil {
		return nil, errors.New("缺少管理服务配置")
	}
	for _, service := range config.Service {
		if service == nil {
			return nil, errors.New("服务配置不能为空")
		}
	}
	c := &Commander{
		tag:    config.Tag,
		listen: config.Listen,
	}

	if err := core.RequireFeatures(ctx, func(om outbound.Manager) {
		c.access.Lock()
		c.ohm = om
		c.access.Unlock()
	}); err != nil {
		return nil, err
	}

	for _, rawConfig := range config.Service {
		config, err := rawConfig.GetInstance()
		if err != nil {
			return nil, err
		}
		rawService, err := common.CreateObject(ctx, config)
		if err != nil {
			return nil, err
		}
		service, ok := rawService.(Service)
		if !ok {
			return nil, errors.New("not a Service.")
		}
		c.services = append(c.services, service)
	}

	return c, nil
}

// Type implements common.HasType.
func (c *Commander) Type() interface{} {
	return (*Commander)(nil)
}

// ServerSnapshot contains no listener, service names, tags or settings.
type ServerSnapshot struct {
	State      proxyman.Lifecycle
	Tag        proxyman.Registration
	Registered bool
}

// Snapshot checks whether the current server still owns its registration.
// Direct listeners do not require a handler. An untagged registration has
// MissingTag even if it is present in the manager.
func (c *Commander) Snapshot() ServerSnapshot {
	for {
		c.access.Lock()
		state, handler, manager := c.state, c.handler, c.ohm
		c.access.Unlock()
		s := c.snapshot(state, handler, manager)
		c.access.Lock()
		current := c.state == state && c.handler == handler
		c.access.Unlock()
		if current {
			return s
		}
	}
}

func (c *Commander) snapshot(state proxyman.Lifecycle, handler *Outbound, manager outbound.Manager) ServerSnapshot {
	s := ServerSnapshot{State: state}
	switch {
	case c.listen != "":
		s.Tag = proxyman.NotRequired
	case c.tag == "":
		s.Tag = proxyman.MissingTag
		if handler != nil && manager != nil {
			for _, h := range manager.ListHandlers(context.Background()) {
				if h == handler {
					s.Registered = true
					break
				}
			}
		}
	case manager != nil:
		h := manager.GetHandler(c.tag)
		switch {
		case h == nil:
			s.Tag = proxyman.Available
		case handler != nil && h == handler:
			s.Tag, s.Registered = proxyman.Registered, true
		default:
			s.Tag = proxyman.Duplicate
		}
	}
	return s
}

func (c *Commander) setState(state proxyman.Lifecycle, handler *Outbound) outbound.Manager {
	c.access.Lock()
	defer c.access.Unlock()
	c.state, c.handler = state, handler
	return c.ohm
}

// Start implements common.Runnable.
func (c *Commander) Start() error {
	c.Lock()
	defer c.Unlock()
	if c.server != nil {
		return nil
	}
	manager := c.setState(proxyman.Starting, nil)
	server := grpc.NewServer()
	for _, service := range c.services {
		service.Register(server)
	}
	listener, handler, err := c.openListener(manager)
	if err != nil {
		server.Stop()
		c.setState(proxyman.Failed, nil)
		return err
	}
	served := make(chan struct{})
	c.server, c.serveDone = server, served
	c.setState(proxyman.Running, handler)
	go func() {
		err := server.Serve(listener)
		close(served)
		if err != nil {
			c.Lock()
			defer c.Unlock()
			// A stopped server may return after its replacement has started.
			if c.server == server {
				c.stop(proxyman.Failed)
				errors.LogError(context.Background(), "管理服务监听已中断")
			}
		}
	}()
	return nil
}

func (c *Commander) openListener(manager outbound.Manager) (net.Listener, *Outbound, error) {
	ctx := context.Background()
	if c.listen != "" {
		var addr net.Addr
		if strings.HasPrefix(c.listen, "/") || strings.HasPrefix(c.listen, "@") {
			addr = &net.UnixAddr{Name: c.listen, Net: "unix"}
		} else {
			tcpAddr, err := net.ResolveTCPAddr("tcp", c.listen)
			if err != nil {
				return nil, nil, err
			}
			addr = tcpAddr
		}
		l, err := internet.ListenSystem(ctx, addr, nil)
		return l, nil, err
	}

	if manager == nil {
		return nil, nil, errors.New("缺少出站处理器管理器")
	}
	listener := &OutboundListener{buffer: make(chan net.Conn, 4), done: done.New()}
	handler := &Outbound{tag: c.tag, listener: listener}
	if c.tag != "" {
		if err := manager.RemoveHandler(ctx, c.tag); err != nil {
			errors.LogInfo(ctx, "移除已有处理器失败")
		}
	}
	if err := manager.AddHandler(ctx, handler); err != nil {
		handler.Close()
		return nil, nil, err
	}
	return listener, handler, nil
}

// Close implements common.Closable.
func (c *Commander) Close() error {
	c.Lock()
	defer c.Unlock()
	return c.stop(proxyman.Closed)
}

// stop runs under the lifecycle lock. Only managers supporting an atomic
// ownership check can safely unregister without deleting a replacement.
func (c *Commander) stop(final proxyman.Lifecycle) error {
	manager := c.setState(proxyman.Closing, c.handler)
	defer c.setState(final, nil)
	if c.server != nil {
		c.server.Stop()
		// Stop can win the race with Serve taking ownership of the listener.
		// Wait for Serve to release it before a restart can bind again.
		<-c.serveDone
		c.server, c.serveDone = nil, nil
	}
	if h := c.handler; h != nil {
		h.Close()
		if manager, ok := manager.(interface {
			RemoveHandlerIfCurrent(context.Context, outbound.Handler) error
		}); ok {
			return manager.RemoveHandlerIfCurrent(context.Background(), h)
		}
	}
	return nil
}

func init() {
	common.Must(common.RegisterConfig((*Config)(nil), func(ctx context.Context, cfg interface{}) (interface{}, error) {
		return NewCommander(ctx, cfg.(*Config))
	}))
}
