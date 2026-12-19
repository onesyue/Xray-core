package observatory

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	v2net "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/common/utils"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/extension"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport/internet/tagged"
	"google.golang.org/protobuf/proto"
)

type Observer struct {
	config *Config
	ctx    context.Context

	statusLock sync.Mutex
	status     []*OutboundStatus

	cancel context.CancelFunc

	ohm        outbound.Manager
	dispatcher routing.Dispatcher
}

func (o *Observer) GetObservation(ctx context.Context) (proto.Message, error) {
	o.statusLock.Lock()
	defer o.statusLock.Unlock()
	return proto.CloneOf(&ObservationResult{Status: o.status}), nil
}

func (o *Observer) Type() interface{} {
	return extension.ObservatoryType()
}

func (o *Observer) Start() error {
	o.statusLock.Lock()
	defer o.statusLock.Unlock()
	if o.cancel == nil && o.config != nil && len(o.config.SubjectSelector) != 0 {
		ctx, cancel := context.WithCancel(o.ctx)
		o.cancel = cancel
		go o.background(ctx)
	}
	return nil
}

func (o *Observer) Close() error {
	o.statusLock.Lock()
	defer o.statusLock.Unlock()
	if o.cancel != nil {
		o.cancel()
		o.cancel = nil
	}
	return nil
}

func (o *Observer) background(ctx context.Context) {
	hs, ok := o.ohm.(outbound.HandlerSelector)
	if !ok {
		errors.LogInfo(o.ctx, "outbound.Manager is not a HandlerSelector")
		return
	}
	interval := time.Duration(o.config.ProbeInterval)
	if interval <= 0 {
		interval = 10 * time.Second
	}
	wait := func() {
		timer := time.NewTimer(interval)
		defer timer.Stop()
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
	}
	probe := func(tag string) {
		result := o.probe(ctx, tag)
		o.updateStatusForResult(ctx, tag, &result)
	}
	for ctx.Err() == nil {
		outbounds := hs.Select(o.config.SubjectSelector)
		o.clearRemovedOutbounds(ctx, outbounds)
		if len(outbounds) == 0 {
			errors.LogWarning(o.ctx, "no outbound matches subjectSelector ", o.config.SubjectSelector)
		} else if !o.config.EnableConcurrency {
			sort.Strings(outbounds)
			for _, tag := range outbounds {
				if ctx.Err() != nil {
					return
				}
				probe(tag)
				wait()
			}
			continue
		} else {
			var probes sync.WaitGroup
			for _, tag := range outbounds {
				if ctx.Err() != nil {
					break
				}
				probes.Go(func() { probe(tag) })
			}
			probes.Wait()
		}
		wait()
	}
}

func (o *Observer) clearRemovedOutbounds(ctx context.Context, outbounds []string) {
	o.statusLock.Lock()
	defer o.statusLock.Unlock()
	if ctx.Err() != nil || len(o.status) == 0 {
		return
	}
	var pruned []*OutboundStatus
	for _, status := range o.status {
		if slices.Contains(outbounds, status.OutboundTag) {
			pruned = append(pruned, status)
		}
	}
	o.status = pruned
}

func (o *Observer) probe(ctx context.Context, outbound string) ProbeResult {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errorCollectorForRequest := newErrorCollector()

	httpTransport := http.Transport{
		Proxy: func(*http.Request) (*url.URL, error) {
			return nil, nil
		},
		DialContext: func(_ context.Context, network string, addr string) (net.Conn, error) {
			dest, err := v2net.ParseDestination(network + ":" + addr)
			if err != nil {
				return nil, errors.New("cannot finish connection").Base(errors.New("cannot understand address").Base(err))
			}
			// Keep the instance values and bound even a late dial to this probe.
			trackedCtx := session.TrackedConnectionError(ctx, errorCollectorForRequest)
			conn, err := tagged.Dialer(trackedCtx, o.dispatcher, dest, outbound)
			if err != nil {
				return nil, errors.New("cannot finish connection").Base(errors.New("cannot dial remote address ", dest).Base(err))
			}
			return conn, nil
		},
		TLSHandshakeTimeout: time.Second * 5,
	}
	httpClient := &http.Client{
		Transport: &httpTransport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
		Jar:     nil,
		Timeout: time.Second * 5,
	}
	defer httpTransport.CloseIdleConnections()
	startTime := time.Now()
	probeURL := "https://www.google.com/generate_204"
	if o.config.ProbeUrl != "" {
		probeURL = o.config.ProbeUrl
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, probeURL, nil)
	if err != nil {
		return ProbeResult{LastErrorReason: "探测地址无效"}
	}
	utils.TryDefaultHeadersWith(req.Header, "nav")
	response, err := httpClient.Do(req)
	if err != nil {
		err = errors.New("outbound failed to relay connection").Base(err)
		errorMessage := "the outbound " + outbound + " is dead: GET request failed:" + err.Error() + "with outbound handler report underlying connection failed"
		errors.LogInfoInner(o.ctx, errorCollectorForRequest.UnderlyingError(), errorMessage)
		return ProbeResult{Alive: false, LastErrorReason: errorMessage}
	}
	response.Body.Close()
	GETTime := time.Since(startTime)
	errors.LogInfo(o.ctx, "the outbound ", outbound, " is alive:", GETTime.Seconds())
	return ProbeResult{Alive: true, Delay: GETTime.Milliseconds()}
}

func (o *Observer) updateStatusForResult(ctx context.Context, outbound string, result *ProbeResult) {
	o.statusLock.Lock()
	defer o.statusLock.Unlock()
	if ctx.Err() != nil {
		return
	}
	var status *OutboundStatus
	if location := o.findStatusLocationLockHolderOnly(outbound); location != -1 {
		status = o.status[location]
	} else {
		status = &OutboundStatus{}
		o.status = append(o.status, status)
	}

	status.LastTryTime = time.Now().Unix()
	status.OutboundTag = outbound
	status.Alive = result.Alive
	if result.Alive {
		status.Delay = result.Delay
		status.LastSeenTime = status.LastTryTime
		status.LastErrorReason = ""
	} else {
		status.LastErrorReason = result.LastErrorReason
		status.Delay = 99999999
	}
}

func (o *Observer) findStatusLocationLockHolderOnly(outbound string) int {
	for i, v := range o.status {
		if v.OutboundTag == outbound {
			return i
		}
	}
	return -1
}

func New(ctx context.Context, config *Config) (*Observer, error) {
	var outboundManager outbound.Manager
	var dispatcher routing.Dispatcher
	err := core.RequireFeatures(ctx, func(om outbound.Manager, rd routing.Dispatcher) {
		outboundManager = om
		dispatcher = rd
	})
	if err != nil {
		return nil, errors.New("Cannot get depended features").Base(err)
	}
	return &Observer{
		config:     config,
		ctx:        ctx,
		ohm:        outboundManager,
		dispatcher: dispatcher,
	}, nil
}

func init() {
	common.Must(common.RegisterConfig((*Config)(nil), func(ctx context.Context, config interface{}) (interface{}, error) {
		return New(ctx, config.(*Config))
	}))
}
