package loopback

import (
	"context"
	"sync/atomic"

	proxyman "github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
)

// DiagnosticSnapshot counts mutually exclusive outcomes of Process calls.
type DiagnosticSnapshot struct {
	Dispatched     uint64
	DispatchErrors uint64
	Canceled       uint64
	Rejected       uint64
}

type diagnosticKey struct{}

type diagnostics struct {
	dispatched, dispatchErrors, canceled, rejected atomic.Uint64
}

// WithDiagnostics counts loopback dispatches in ctx and its descendants.
// Snapshots contain no routing tags or destinations.
func WithDiagnostics(ctx context.Context) (context.Context, func() DiagnosticSnapshot) {
	d := new(diagnostics)
	return context.WithValue(ctx, diagnosticKey{}, d), func() DiagnosticSnapshot {
		return DiagnosticSnapshot{
			Dispatched:     d.dispatched.Load(),
			DispatchErrors: d.dispatchErrors.Load(),
			Canceled:       d.canceled.Load(),
			Rejected:       d.rejected.Load(),
		}
	}
}

type Loopback struct {
	inboundTag         string
	sniffingRequest    session.SniffingRequest
	dispatcherInstance routing.Dispatcher
}

func (l *Loopback) Process(ctx context.Context, link *transport.Link, _ internet.Dialer) error {
	d, _ := ctx.Value(diagnosticKey{}).(*diagnostics)
	if err := ctx.Err(); err != nil && !session.TimeoutOnlyFromContext(ctx) {
		if d != nil {
			d.canceled.Add(1)
		}
		return err
	}
	outbounds := session.OutboundsFromContext(ctx)
	var ob *session.Outbound
	if len(outbounds) != 0 {
		ob = outbounds[len(outbounds)-1]
	}
	if ob == nil || !ob.Target.IsValid() || ob.Target.Address == nil {
		if d != nil {
			d.rejected.Add(1)
		}
		return errors.New("target not specified.")
	}
	if l.dispatcherInstance == nil || link == nil {
		if d != nil {
			d.rejected.Add(1)
		}
		return errors.New("missing loopback dispatcher or link")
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
	inbound.Tag = l.inboundTag
	ctx = session.ContextWithInbound(ctx, inbound)

	err := l.dispatcherInstance.DispatchLink(ctx, destination, link)
	if err != nil {
		if d != nil {
			d.dispatchErrors.Add(1)
		}
		return errors.New(ctx, "failed to process loopback connection").Base(err)
	}
	if d != nil {
		d.dispatched.Add(1)
	}
	return nil
}

func (l *Loopback) init(config *Config, dispatcherInstance routing.Dispatcher) error {
	if err := config.Validate(); err != nil {
		return err
	}
	if dispatcherInstance == nil {
		return errors.New("missing loopback dispatcher")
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
		if config.(*Config) == nil {
			return nil, errors.New("missing loopback config")
		}
		err := core.RequireFeatures(ctx, func(dispatcherInstance routing.Dispatcher) error {
			return l.init(config.(*Config), dispatcherInstance)
		})
		return l, err
	}))
}
