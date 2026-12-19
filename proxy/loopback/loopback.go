package loopback

import (
	"context"

	proxyman "github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
)

type Loopback struct {
	inboundTag         string
	sniffingRequest    session.SniffingRequest
	dispatcherInstance routing.Dispatcher
}

func (l *Loopback) Process(ctx context.Context, link *transport.Link, _ internet.Dialer) error {
	if err := ctx.Err(); err != nil && !session.TimeoutOnlyFromContext(ctx) {
		return err
	}
	outbounds := session.OutboundsFromContext(ctx)
	if len(outbounds) == 0 {
		return errors.New("target not specified.")
	}
	ob := outbounds[len(outbounds)-1]
	if ob == nil || !ob.Target.IsValid() || ob.Target.Address == nil {
		return errors.New("target not specified.")
	}
	if l.dispatcherInstance == nil {
		return errors.New("missing loopback dispatcher")
	}
	ob.Name = "loopback"
	destination := ob.Target

	errors.LogInfo(ctx, "opening connection to ", destination)
	content := new(session.Content)
	content.SkipDNSResolve = true
	content.SniffingRequest = l.sniffingRequest

	ctx = session.ContextWithContent(ctx, content)
	inbound := &session.Inbound{}
	originInbound := session.InboundFromContext(ctx)
	if originInbound != nil {
		// get a shallow copy to avoid modifying the inbound tag in upstream context
		*inbound = *originInbound
	}
	// An empty configured tag intentionally clears the upstream tag on this copy.
	inbound.Tag = l.inboundTag
	ctx = session.ContextWithInbound(ctx, inbound)

	err := l.dispatcherInstance.DispatchLink(ctx, destination, link)
	if err != nil {
		return errors.New(ctx, "failed to process loopback connection").Base(err)
	}
	return nil
}

func (l *Loopback) init(config *Config, dispatcherInstance routing.Dispatcher) error {
	if err := config.Validate(); err != nil {
		return err
	}
	var request session.SniffingRequest
	if config.Sniffing.GetEnabled() {
		var err error
		request, err = proxyman.BuildSniffingRequest(config.Sniffing)
		if err != nil {
			return errors.New("failed to build loopback sniffing request").Base(err)
		}
	}
	l.dispatcherInstance = dispatcherInstance
	l.inboundTag = config.InboundTag
	l.sniffingRequest = request
	return nil
}

func init() {
	common.Must(common.RegisterConfig((*Config)(nil), func(ctx context.Context, config interface{}) (interface{}, error) {
		l := new(Loopback)
		err := core.RequireFeatures(ctx, func(dispatcherInstance routing.Dispatcher) error {
			return l.init(config.(*Config), dispatcherInstance)
		})
		return l, err
	}))
}
