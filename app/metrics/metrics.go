package metrics

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"expvar"
	stdnet "net"
	"net/http"
	"net/http/pprof"
	"strings"
	"sync"

	"github.com/xtls/xray-core/app/observatory"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/signal/done"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/extension"
	"github.com/xtls/xray-core/features/outbound"
	feature_stats "github.com/xtls/xray-core/features/stats"
)

type MetricsHandler struct {
	instance *core.Instance
	tag      string
	listen   string

	mu sync.Mutex // serialize Start and Close
	// Feature resolution may finish after construction. Never hold access
	// while calling a manager or serving requests.
	access       sync.RWMutex
	ohm          outbound.Manager
	statsManager feature_stats.Manager
	server       *http.Server
	tcpListener  xnet.Listener
	handler      *Outbound
}

// NewMetricsHandler creates a new MetricsHandler based on the given config.
func NewMetricsHandler(ctx context.Context, config *Config) (*MetricsHandler, error) {
	if config == nil || ctx == nil {
		return nil, errors.New("缺少指标配置或上下文")
	}
	instance := core.FromContext(ctx)
	if instance == nil {
		return nil, errors.New("缺少核心实例")
	}
	c := &MetricsHandler{
		instance: instance,
		tag:      config.Tag,
		listen:   config.Listen,
	}
	err := c.instance.RequireFeatures(func(om outbound.Manager, sm feature_stats.Manager) {
		c.access.Lock()
		c.statsManager = sm
		c.ohm = om
		c.access.Unlock()
	}, false)
	if err != nil {
		return nil, err
	}
	return c, nil
}

func (p *MetricsHandler) registry() feature_stats.Manager {
	if p == nil {
		return nil
	}
	p.access.RLock()
	defer p.access.RUnlock()
	return p.statsManager
}

func (p *MetricsHandler) Type() interface{} {
	return (*MetricsHandler)(nil)
}

func (p *MetricsHandler) Start() error {
	if p == nil {
		return errors.New("缺少指标处理器")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.access.RLock()
	running, manager := p.server != nil, p.ohm
	p.access.RUnlock()
	if running {
		return nil
	}
	if p.tag != "" && manager == nil {
		return errors.New("缺少出站处理器管理器")
	}
	if p.tag == "" && p.listen == "" {
		return errors.New("metrics must have a tag or listen address")
	}
	server := &http.Server{Handler: p.httpHandler()}

	var tcp xnet.Listener
	if p.listen != "" {
		var err error
		tcp, err = xnet.Listen("tcp", p.listen)
		if err != nil {
			return err
		}
	}

	var handler *Outbound
	if p.tag != "" {
		handler = &Outbound{tag: p.tag, listener: &OutboundListener{
			buffer: make(chan xnet.Conn, 4),
			done:   done.New(),
		}}
		if err := manager.RemoveHandler(context.Background(), p.tag); err != nil {
			errors.LogInfo(context.Background(), "failed to remove existing handler")
		}
		if err := manager.AddHandler(context.Background(), handler); err != nil {
			// A competing registration may own the tag. Close only our resources.
			_ = handler.Close()
			if tcp != nil {
				if closeErr := tcp.Close(); closeErr != nil {
					return errors.Combine(err, closeErr)
				}
			}
			return err
		}
	}

	p.access.Lock()
	p.server, p.tcpListener, p.handler = server, tcp, handler
	p.access.Unlock()
	if tcp != nil {
		errors.LogInfo(context.Background(), "Metrics server listening on ", p.listen)
		go p.serve(tcp, server)
	}
	if handler != nil {
		go p.serve(handler.listener, server)
	}
	return nil
}

func (p *MetricsHandler) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.access.Lock()
	server, tcp, handler, manager := p.server, p.tcpListener, p.handler, p.ohm
	p.server, p.tcpListener, p.handler = nil, nil, nil
	p.access.Unlock()
	if server == nil {
		return nil
	}
	var errs []error
	// Close active connections as well as listeners. Serve may not yet
	// have registered either listener, so close both explicitly too.
	if err := server.Close(); !isClosedListenerError(err) {
		errs = append(errs, err)
	}
	if tcp != nil {
		if err := tcp.Close(); !isClosedListenerError(err) {
			errs = append(errs, err)
		}
	}
	if handler != nil {
		errs = append(errs, handler.Close())
		// A lookup followed by removal by tag could delete a replacement.
		if owner, ok := manager.(interface {
			RemoveHandlerIfCurrent(context.Context, outbound.Handler) error
		}); ok {
			if err := owner.RemoveHandlerIfCurrent(context.Background(), handler); err != nil {
				errors.LogInfo(context.Background(), "failed to remove metrics handler")
			}
		}
	}
	return errors.Combine(errs...)
}

func (p *MetricsHandler) serve(listener xnet.Listener, server *http.Server) {
	if err := server.Serve(listener); err != nil && !isClosedListenerError(err) {
		errors.LogErrorInner(context.Background(), err, "failed to start metrics server")
	}
}

func isClosedListenerError(err error) bool {
	if err == nil {
		return true
	}
	if stderrors.Is(err, stdnet.ErrClosed) || stderrors.Is(err, http.ErrServerClosed) {
		return true
	}
	errText := err.Error()
	return strings.Contains(errText, "listen closed") ||
		strings.Contains(errText, "use of closed network connection")
}

func (p *MetricsHandler) httpHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/vars", p.handleDebugVars)
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}

func (p *MetricsHandler) handleDebugVars(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	vars := map[string]json.RawMessage{}
	expvar.Do(func(kv expvar.KeyValue) {
		value := json.RawMessage(kv.Value.String())
		if !json.Valid(value) {
			value = json.RawMessage("null")
		}
		vars[kv.Key] = value
	})
	vars["stats"] = marshalJSON(p.stats())
	vars["observatory"] = marshalJSON(p.observatoryStatus(r.Context()))

	payload, err := json.Marshal(vars)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Write(payload)
}

func marshalJSON(value interface{}) json.RawMessage {
	data, err := json.Marshal(value)
	if err != nil {
		return json.RawMessage("null")
	}
	return data
}

func (p *MetricsHandler) stats() map[string]map[string]map[string]int64 {
	resp := map[string]map[string]map[string]int64{
		"inbound":  {},
		"outbound": {},
		"user":     {},
	}
	manager := p.registry()
	if manager == nil {
		return resp
	}
	manager.VisitCounters(func(name string, counter feature_stats.Counter) bool {
		nameSplit := strings.Split(name, ">>>")
		if len(nameSplit) < 4 || counter == nil {
			return true
		}
		typeName, tagOrUser, direction := nameSplit[0], nameSplit[1], nameSplit[3]
		items, found := resp[typeName]
		if !found {
			items = map[string]map[string]int64{}
			resp[typeName] = items
		}
		if item, found := items[tagOrUser]; found {
			item[direction] = counter.Value()
		} else {
			items[tagOrUser] = map[string]int64{
				direction: counter.Value(),
			}
		}
		return true
	})
	return resp
}

func (p *MetricsHandler) observatoryStatus(ctx context.Context) interface{} {
	if p == nil || p.instance == nil {
		return nil
	}
	feature := p.instance.GetFeature(extension.ObservatoryType())
	observer, ok := feature.(extension.Observatory)
	if !ok {
		return nil
	}
	return readObservation(ctx, observer)
}

func readObservation(ctx context.Context, observer extension.Observatory) interface{} {
	msg, err := observer.GetObservation(ctx)
	if err != nil {
		return err
	}
	result, ok := msg.(*observatory.ObservationResult)
	if !ok {
		return nil
	}
	resp := map[string]*observatory.OutboundStatus{}
	for _, x := range result.GetStatus() {
		if x != nil {
			resp[x.OutboundTag] = x
		}
	}
	return resp
}

func init() {
	common.Must(common.RegisterConfig((*Config)(nil), func(ctx context.Context, cfg interface{}) (interface{}, error) {
		return NewMetricsHandler(ctx, cfg.(*Config))
	}))
}
