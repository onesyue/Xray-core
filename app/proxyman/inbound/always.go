package inbound

import (
	"context"
	stderrors "errors"
	"slices"
	"sync"

	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/app/proxyman/internal/handlers"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/mux"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/features/stats"
	"github.com/xtls/xray-core/proxy"
	"github.com/xtls/xray-core/transport/internet"
	"google.golang.org/protobuf/proto"
)

func getStatCounter(v *core.Instance, tag string) (stats.Counter, stats.Counter) {
	var uplinkCounter stats.Counter
	var downlinkCounter stats.Counter

	pm, _ := v.GetFeature(policy.ManagerType()).(policy.Manager)
	statsManager, _ := v.GetFeature(stats.ManagerType()).(stats.Manager)
	if tag == "" || pm == nil || statsManager == nil {
		return nil, nil
	}
	settings := pm.ForSystem().Stats
	if settings.InboundUplink {
		name := "inbound>>>" + tag + ">>>traffic>>>uplink"
		c, _ := statsManager.GetOrRegisterCounter(name)
		if c != nil {
			uplinkCounter = c
		}
	}
	if settings.InboundDownlink {
		name := "inbound>>>" + tag + ">>>traffic>>>downlink"
		c, _ := statsManager.GetOrRegisterCounter(name)
		if c != nil {
			downlinkCounter = c
		}
	}

	return uplinkCounter, downlinkCounter
}

type AlwaysOnInboundHandler struct {
	lifecycle      sync.Mutex
	state          proxyman.Lifecycle
	stopErr        error
	closeErr       error
	proxyConfig    interface{}
	receiverConfig *proxyman.ReceiverConfig
	proxy          proxy.Inbound
	workers        []worker
	mux            *mux.Server
	tag            string
}

func validateReceiverConfig(rc *proxyman.ReceiverConfig) error {
	for _, addr := range []*net.IPOrDomain{rc.Listen, rc.StreamSettings.GetAddress()} {
		if addr != nil && (handlers.IsNil(addr.Address) || addr.AsAddress() == nil) {
			return errors.New("invalid inbound address")
		}
	}
	for _, pr := range rc.PortList.GetRange() {
		if pr == nil || pr.From > pr.To || pr.To > 65535 {
			return errors.New("invalid inbound port range")
		}
	}
	if s := rc.StreamSettings; s != nil && (slices.Contains(s.TransportSettings, nil) ||
		slices.Contains(s.SecuritySettings, nil) || slices.Contains(s.Tcpmasks, nil) || slices.Contains(s.Udpmasks, nil)) {
		return errors.New("missing inbound stream settings")
	}
	if s := rc.SniffingSettings; s != nil && (slices.Contains(s.DomainsExcluded, nil) || slices.Contains(s.IpsExcluded, nil)) {
		return errors.New("missing inbound sniffing rule")
	}
	return nil
}

func NewAlwaysOnInboundHandler(ctx context.Context, tag string, receiverConfig *proxyman.ReceiverConfig, proxyConfig interface{}) (*AlwaysOnInboundHandler, error) {
	if receiverConfig == nil || handlers.IsNil(proxyConfig) {
		return nil, errors.New("入站处理器配置不完整")
	}
	if handlers.IsNil(ctx) || core.FromContext(ctx) == nil {
		return nil, errors.New("missing inbound core context")
	}
	if err := validateReceiverConfig(receiverConfig); err != nil {
		return nil, err
	}
	sniffingRequest, err := proxyman.BuildSniffingRequest(receiverConfig.SniffingSettings)
	if err != nil {
		return nil, err
	}
	src := net.TCPDestination(net.AnyIP, 0)
	if receiverConfig.Listen != nil {
		src.Address = receiverConfig.Listen.AsAddress()
	}
	if receiverConfig.PortList != nil && len(receiverConfig.PortList.Range) > 0 {
		src.Port = net.Port(receiverConfig.PortList.Range[0].From)
	}
	mss, err := internet.ToMemoryStreamConfig(receiverConfig.StreamSettings)
	if err != nil {
		return nil, errors.New("failed to parse stream config").Base(err)
	}

	newCtx := session.ContextWithInbound(ctx, &session.Inbound{Tag: tag, Source: src})
	newCtx = session.ContextWithContent(newCtx, &session.Content{SniffingRequest: sniffingRequest})
	newCtx = session.ContextWithStreamSettings(newCtx, mss)

	rawProxy, err := common.CreateObject(newCtx, proxyConfig)
	if err != nil {
		return nil, err
	}
	p, ok := rawProxy.(proxy.Inbound)
	if !ok || handlers.IsNil(p) {
		return nil, errors.New("not an inbound proxy.")
	}

	h := &AlwaysOnInboundHandler{
		receiverConfig: receiverConfig,
		proxyConfig:    proxyConfig,
		proxy:          p,
		mux:            mux.NewServer(ctx),
		tag:            tag,
	}

	dispatcher := withDiagnosticDispatcher(ctx, h.mux)
	uplinkCounter, downlinkCounter := getStatCounter(core.FromContext(ctx), tag)

	nl := p.Network()
	pl := receiverConfig.PortList
	address := receiverConfig.Listen.AsAddress()
	if address == nil {
		address = net.AnyIP
	}

	if receiverConfig.ReceiveOriginalDestination {
		if mss.SocketSettings == nil {
			mss.SocketSettings = &internet.SocketConfig{}
		}
		if mss.SocketSettings.Tproxy == internet.SocketConfig_Off {
			mss.SocketSettings.Tproxy = internet.SocketConfig_Redirect
		}
		mss.SocketSettings.ReceiveOriginalDestAddress = true
	}
	if pl == nil {
		if net.HasNetwork(nl, net.Network_UNIX) {
			errors.LogDebug(ctx, "creating unix domain socket worker on ", address)

			worker := &dsWorker{
				address:         address,
				proxy:           p,
				stream:          mss,
				tag:             tag,
				dispatcher:      dispatcher,
				sniffingRequest: sniffingRequest,
				uplinkCounter:   uplinkCounter,
				downlinkCounter: downlinkCounter,
				ctx:             ctx,
			}
			h.workers = append(h.workers, worker)
		}
	}
	if pl != nil {
		for _, pr := range pl.Range {
			for port := pr.From; port <= pr.To; port++ {
				if net.HasNetwork(nl, net.Network_TCP) {
					errors.LogDebug(ctx, "creating stream worker on ", address, ":", port)

					worker := &tcpWorker{
						address:         address,
						port:            net.Port(port),
						proxy:           p,
						stream:          mss,
						recvOrigDest:    receiverConfig.ReceiveOriginalDestination,
						tag:             tag,
						dispatcher:      dispatcher,
						sniffingRequest: sniffingRequest,
						uplinkCounter:   uplinkCounter,
						downlinkCounter: downlinkCounter,
						ctx:             ctx,
					}
					h.workers = append(h.workers, worker)
				}

				if net.HasNetwork(nl, net.Network_UDP) {
					worker := &udpWorker{
						tag:             tag,
						proxy:           p,
						address:         address,
						port:            net.Port(port),
						dispatcher:      dispatcher,
						sniffingRequest: sniffingRequest,
						uplinkCounter:   uplinkCounter,
						downlinkCounter: downlinkCounter,
						stream:          mss,
						ctx:             ctx,
					}
					h.workers = append(h.workers, worker)
				}
			}
		}
	}

	return h, nil
}

// Start implements common.Runnable.
func (h *AlwaysOnInboundHandler) Start() error {
	h.lifecycle.Lock()
	defer h.lifecycle.Unlock()
	switch h.state {
	case proxyman.Running:
		return nil
	case proxyman.Closing, proxyman.Closed:
		return errors.New("inbound handler stopped")
	}
	// for inbound without worker (TUN)
	if run, ok := h.proxy.(common.Runnable); ok {
		if err := run.Start(); err != nil {
			return stderrors.Join(errors.New("failed to start proxy").Base(err), h.closeLocked())
		}
	}
	for _, worker := range h.workers {
		if err := worker.Start(); err != nil {
			return stderrors.Join(err, h.closeLocked())
		}
	}
	h.state = proxyman.Running
	return nil
}

// StopAccepting closes listener hubs only. Protocol validators and active
// connection goroutines remain alive until the manager's final Close.
func (h *AlwaysOnInboundHandler) StopAccepting() error {
	h.lifecycle.Lock()
	defer h.lifecycle.Unlock()
	if h.state == proxyman.Closing || h.state == proxyman.Closed {
		return h.stopErr
	}
	h.state = proxyman.Closing
	var errs []error
	for _, worker := range h.workers {
		errs = append(errs, worker.StopAccepting())
	}
	if err := errors.Combine(errs...); err != nil {
		h.stopErr = errors.New("failed to stop inbound listeners").Base(err)
	}
	return h.stopErr
}

// Close implements common.Closable.
func (h *AlwaysOnInboundHandler) Close() error {
	h.lifecycle.Lock()
	defer h.lifecycle.Unlock()
	if h.state == proxyman.Closed {
		return h.closeErr
	}
	return h.closeLocked()
}

func (h *AlwaysOnInboundHandler) closeLocked() error {
	h.state = proxyman.Closed
	var errs []error
	for _, worker := range h.workers {
		errs = append(errs, worker.closeWorker())
	}
	if h.mux != nil {
		errs = append(errs, h.mux.Close())
	}
	// All listeners share this proxy. Only its owner closes it.
	errs = append(errs, common.Close(h.proxy))
	if err := errors.Combine(errs...); err != nil {
		h.closeErr = errors.New("failed to close all resources").Base(err)
	}
	return h.closeErr
}

func (h *AlwaysOnInboundHandler) Tag() string {
	return h.tag
}

func (h *AlwaysOnInboundHandler) GetInbound() proxy.Inbound {
	return h.proxy
}

// ReceiverSettings implements inbound.Handler.
func (h *AlwaysOnInboundHandler) ReceiverSettings() *serial.TypedMessage {
	return serial.ToTypedMessage(h.receiverConfig)
}

// ProxySettings implements inbound.Handler.
func (h *AlwaysOnInboundHandler) ProxySettings() *serial.TypedMessage {
	if v, ok := h.proxyConfig.(proto.Message); ok {
		return serial.ToTypedMessage(v)
	}
	return nil
}
