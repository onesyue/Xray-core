package reverse

import (
	"context"
	"sync"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/mux"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/common/signal"
	"github.com/xtls/xray-core/common/task"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/pipe"
	"google.golang.org/protobuf/proto"
)

// Bridge is a component in reverse proxy, that relays connections from Portal to local address.
type Bridge struct {
	dispatcher  routing.Dispatcher
	tag         string
	domain      string
	mu          sync.Mutex
	ctx         context.Context
	cancel      context.CancelFunc
	workers     []*BridgeWorker
	monitorTask *task.Periodic
}

// NewBridge creates a new Bridge instance.
func NewBridge(config *BridgeConfig, dispatcher routing.Dispatcher) (*Bridge, error) {
	if config.Tag == "" {
		return nil, errors.New("bridge tag is empty")
	}
	if config.Domain == "" {
		return nil, errors.New("bridge domain is empty")
	}

	b := &Bridge{
		dispatcher: dispatcher,
		tag:        config.Tag,
		domain:     config.Domain,
	}
	b.monitorTask = &task.Periodic{
		Execute:  b.monitor,
		Interval: time.Second * 2,
	}
	return b, nil
}

func (b *Bridge) monitor() error {
	b.mu.Lock()
	ctx := b.ctx
	if ctx == nil {
		// Close may have run between Start unlocking and starting the task.
		defer b.mu.Unlock()
		return b.monitorTask.Close()
	}
	var connections, active uint64
	live := b.workers[:0]
	for _, w := range b.workers {
		if w.Closed() {
			w.Close()
			continue
		}
		// Draining workers no longer count towards capacity, but remain
		// owned by the bridge until they finish or the bridge shuts down.
		live = append(live, w)
		if w.IsActive() {
			connections += uint64(w.Connections())
			active++
		}
	}
	clear(b.workers[len(live):])
	b.workers = live
	b.mu.Unlock()

	if active == 0 || connections/active > 16 {
		worker, err := newBridgeWorker(ctx, b.domain, b.tag, b.dispatcher)
		if err != nil {
			if ctx.Err() == nil {
				errors.LogWarningInner(context.Background(), err, "failed to create bridge worker")
			}
			return nil
		}
		b.mu.Lock()
		if ctx.Err() == nil {
			b.workers = append(b.workers, worker)
		} else {
			worker.Close()
		}
		b.mu.Unlock()
	}
	return nil
}

func (b *Bridge) Start() error {
	b.mu.Lock()
	if b.ctx == nil {
		b.ctx, b.cancel = context.WithCancel(context.Background())
	}
	b.mu.Unlock()
	return b.monitorTask.Start()
}

func (b *Bridge) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.cancel != nil {
		b.cancel()
		b.ctx, b.cancel = nil, nil
	}
	for _, w := range b.workers {
		w.Close()
	}
	b.workers = nil
	return b.monitorTask.Close()
}

type BridgeWorker struct {
	mu         sync.RWMutex
	Tag        string
	Worker     *mux.ServerWorker
	Dispatcher routing.Dispatcher
	State      Control_State
	Timer      *signal.ActivityTimer
}

func NewBridgeWorker(domain string, tag string, d routing.Dispatcher) (*BridgeWorker, error) {
	return newBridgeWorker(context.Background(), domain, tag, d)
}

func newBridgeWorker(ctx context.Context, domain string, tag string, d routing.Dispatcher) (*BridgeWorker, error) {
	dispatchCtx := session.ContextWithInbound(ctx, &session.Inbound{
		Tag: tag,
	})
	link, err := d.Dispatch(dispatchCtx, net.Destination{
		Network: net.Network_TCP,
		Address: net.DomainAddress(domain),
		Port:    0,
	})
	if err != nil {
		return nil, err
	}

	w := &BridgeWorker{
		Dispatcher: d,
		Tag:        tag,
	}

	// The mux reader can dispatch a control frame before construction returns.
	w.mu.Lock()
	defer w.mu.Unlock()
	worker, err := mux.NewServerWorker(ctx, w, link)
	if err != nil {
		return nil, err
	}
	w.Worker = worker

	terminate := func() {
		worker.Close()
	}
	w.Timer = signal.CancelAfterInactivity(ctx, terminate, 60*time.Second)
	return w, nil
}

func (w *BridgeWorker) Type() interface{} {
	return routing.DispatcherType()
}

func (w *BridgeWorker) Start() error {
	return nil
}

func (w *BridgeWorker) Close() error {
	if w.Timer != nil {
		w.Timer.SetTimeout(0)
	}
	if w.Worker != nil {
		return w.Worker.Close()
	}
	return nil
}

func (w *BridgeWorker) IsActive() bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.State == Control_ACTIVE && w.Worker != nil && !w.Worker.Closed()
}

func (w *BridgeWorker) Closed() bool {
	return w.Worker.Closed()
}

func (w *BridgeWorker) Connections() uint32 {
	return w.Worker.ActiveConnections()
}

func (w *BridgeWorker) applyControl(mb buf.MultiBuffer) error {
	defer buf.ReleaseMulti(mb)
	for _, b := range mb {
		var ctl Control
		if err := proto.Unmarshal(b.Bytes(), &ctl); err != nil {
			return err
		}
		w.mu.Lock()
		w.State = ctl.State
		w.mu.Unlock()
	}
	return nil
}

func (w *BridgeWorker) handleInternalConn(ctx context.Context, link *transport.Link) {
	w.mu.RLock()
	timer := w.Timer
	w.mu.RUnlock()
	stop := context.AfterFunc(ctx, func() { common.Interrupt(link.Reader) })
	defer stop()
	for {
		mb, err := link.Reader.ReadMultiBuffer()
		// A reader may return a final batch together with EOF.
		if parseErr := w.applyControl(mb); parseErr != nil {
			errors.LogInfoInner(context.Background(), parseErr, "failed to parse proto message")
			if timer != nil {
				timer.SetTimeout(0)
			}
			return
		}
		if err != nil {
			if timer != nil {
				if w.Closed() {
					timer.SetTimeout(0)
				} else {
					timer.SetTimeout(24 * time.Hour)
				}
			}
			return
		}
		if timer != nil {
			timer.Update()
		}
	}
}

func (w *BridgeWorker) Dispatch(ctx context.Context, dest net.Destination) (*transport.Link, error) {
	if !isInternalDomain(dest) {
		if session.InboundFromContext(ctx) == nil {
			ctx = session.ContextWithInbound(ctx, &session.Inbound{
				Tag: w.Tag,
			})
		}
		return w.Dispatcher.Dispatch(ctx, dest)
	}

	opt := []pipe.Option{pipe.WithSizeLimit(16 * 1024)}
	uplinkReader, uplinkWriter := pipe.New(opt...)
	downlinkReader, downlinkWriter := pipe.New(opt...)

	go func() {
		defer uplinkWriter.Close()
		w.handleInternalConn(ctx, &transport.Link{Reader: downlinkReader, Writer: uplinkWriter})
	}()

	return &transport.Link{
		Reader: uplinkReader,
		Writer: downlinkWriter,
	}, nil
}

func (w *BridgeWorker) DispatchLink(ctx context.Context, dest net.Destination, link *transport.Link) error {
	if !isInternalDomain(dest) {
		if session.InboundFromContext(ctx) == nil {
			ctx = session.ContextWithInbound(ctx, &session.Inbound{
				Tag: w.Tag,
			})
		}
		return w.Dispatcher.DispatchLink(ctx, dest, link)
	}
	w.handleInternalConn(ctx, link)

	return nil
}
