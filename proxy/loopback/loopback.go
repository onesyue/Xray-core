package loopback

import (
	"context"
	"strings"
	"sync/atomic"

	proxyman "github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
)

// DiagnosticSnapshot counts rejections before dispatch and failures from
// DispatchLink. DispatchErrors includes a missing link or dispatcher.
type DiagnosticSnapshot struct {
	Canceled, InvalidTarget, DispatchErrors uint64
}

type diagnosticKey struct{}
type diagnosticCounters struct {
	canceled, invalidTarget, dispatchErrors atomic.Uint64
}

// WithDiagnostics enables aggregate counters for ctx and its descendants.
func WithDiagnostics(ctx context.Context) (context.Context, func() DiagnosticSnapshot) {
	d := new(diagnosticCounters)
	return context.WithValue(ctx, diagnosticKey{}, d), func() DiagnosticSnapshot {
		return DiagnosticSnapshot{
			Canceled: d.canceled.Load(), InvalidTarget: d.invalidTarget.Load(), DispatchErrors: d.dispatchErrors.Load(),
		}
	}
}

type Loopback struct {
	inboundTag         string
	sniffingRequest    session.SniffingRequest
	dispatcherInstance routing.Dispatcher
}

func validTarget(dest net.Destination) bool {
	if dest.Address == nil {
		return false
	}
	if dest.Network == net.Network_UNIX {
		return dest.Address.Family().IsDomain() && dest.Address.Domain() != ""
	}
	if (dest.Network != net.Network_TCP && dest.Network != net.Network_UDP) || dest.Port == 0 {
		return false
	}
	if dest.Address.Family().IsDomain() {
		host := dest.Address.Domain()
		return host != "" && !strings.ContainsAny(host, " \t\r\n\x00")
	}
	return true
}

func (l *Loopback) Process(ctx context.Context, link *transport.Link, _ internet.Dialer) error {
	diag, _ := ctx.Value(diagnosticKey{}).(*diagnosticCounters)
	if err := ctx.Err(); err != nil && !session.TimeoutOnlyFromContext(ctx) {
		if diag != nil {
			diag.canceled.Add(1)
		}
		return err
	}
	outbounds := session.OutboundsFromContext(ctx)
	var ob *session.Outbound
	if len(outbounds) != 0 {
		ob = outbounds[len(outbounds)-1]
	}
	if ob == nil || !validTarget(ob.Target) {
		if diag != nil {
			diag.invalidTarget.Add(1)
		}
		return errors.New("target not specified.")
	}
	if l.dispatcherInstance == nil || link == nil {
		if diag != nil {
			diag.dispatchErrors.Add(1)
		}
		return errors.New("missing loopback dispatcher or link")
	}
	ob.Name = "loopback"
	destination := ob.Target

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
		if diag != nil {
			diag.dispatchErrors.Add(1)
		}
		return errors.New(ctx, "failed to process loopback connection").Base(err)
	}
	return nil
}

func (l *Loopback) init(config *Config, dispatcherInstance routing.Dispatcher) error {
	if err := config.Validate(); err != nil {
		return err
	}
	l.dispatcherInstance = dispatcherInstance
	l.inboundTag = config.InboundTag
	if config.Sniffing.GetEnabled() {
		request, err := proxyman.BuildSniffingRequest(config.Sniffing)
		if err != nil {
			return errors.New("failed to build loopback sniffing request").Base(err)
		}
		l.sniffingRequest = request
	}
	return nil
}

func init() {
	common.Must(common.RegisterConfig((*Config)(nil), func(ctx context.Context, config interface{}) (interface{}, error) {
		cfg := config.(*Config)
		if cfg == nil {
			return nil, errors.New("missing loopback config")
		}
		l := new(Loopback)
		err := core.RequireFeatures(ctx, func(dispatcherInstance routing.Dispatcher) error {
			return l.init(cfg, dispatcherInstance)
		})
		return l, err
	}))
}
