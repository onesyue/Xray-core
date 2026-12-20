package inbound

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
)

func TestUDPWorkerLifecycle(t *testing.T) {
	ctx, snapshot := WithDiagnostics(t.Context())
	w := &udpWorker{proxy: new(countedInbound), address: net.LocalHostDomain, ctx: ctx}
	t.Cleanup(func() { _ = w.closeWorker() })
	var group sync.WaitGroup
	for range 16 {
		group.Go(func() {
			if err := w.Start(); err != nil {
				t.Error(err)
			}
			_ = snapshot()
		})
	}
	group.Wait()
	if w.cone || snapshot() != (DiagnosticSnapshot{WorkerStarts: 1}) {
		t.Fatalf("unexpected UDP start: cone=%v, %+v", w.cone, snapshot())
	}
	conn, _ := w.getConnection(connID{src: net.UDPDestination(net.LocalHostIP, 1)})
	if conn == nil || !conn.LocalAddr().(*net.UDPAddr).IP.Equal(net.LocalHostIP.IP()) {
		t.Fatal("localhost was not resolved")
	}
	if err := w.StopAccepting(); err != nil || conn.ctx.Err() != nil {
		t.Fatal("drain must leave the existing session alive", err)
	}
	for range 16 {
		group.Go(func() {
			if err := w.closeWorker(); err != nil {
				t.Error(err)
			}
		})
	}
	group.Wait()
	if conn.ctx.Err() == nil || w.checker != nil || w.activeConn != nil || w.Start() == nil {
		t.Fatal("closed UDP worker retained resources or restarted")
	}
	if got := snapshot(); got != (DiagnosticSnapshot{WorkerStarts: 1, WorkerStops: 1}) {
		t.Fatalf("duplicate lifecycle events: %+v", got)
	}
}

type pendingListener struct {
	entered, release chan struct{}
	closes           int
}

func (*pendingListener) Addr() net.Addr { return &net.TCPAddr{} }
func (l *pendingListener) Close() error { l.closes++; return nil }

func init() {
	common.Must(internet.RegisterTransportListener("test-pending-inbound", func(_ context.Context, _ net.Address, _ net.Port, stream *internet.MemoryStreamConfig, _ internet.ConnHandler) (internet.Listener, error) {
		l := stream.ProtocolSettings.(*pendingListener)
		close(l.entered)
		<-l.release
		return l, nil
	}))
}

func TestWorkersRaceStartStop(t *testing.T) {
	for _, network := range []net.Network{net.Network_TCP, net.Network_UNIX, net.Network_UDP} {
		l := &pendingListener{entered: make(chan struct{}), release: make(chan struct{})}
		stream := &internet.MemoryStreamConfig{ProtocolName: "test-pending-inbound", ProtocolSettings: l}
		p := new(countedInbound)
		var w worker
		switch network {
		case net.Network_TCP:
			w = &tcpWorker{proxy: p, address: net.LocalHostIP, port: 1, stream: stream}
		case net.Network_UNIX:
			w = &dsWorker{proxy: p, address: net.DomainAddress("socket"), stream: stream}
		case net.Network_UDP:
			w = &udpWorker{proxy: p, address: net.LocalHostIP}
		}
		var group sync.WaitGroup
		if network != net.Network_UDP {
			group.Go(func() {
				if err := w.Start(); err != nil {
					t.Error(err)
				}
			})
			<-l.entered
		}
		for range 8 {
			group.Go(func() { _ = w.Start() })
			group.Go(func() {
				if err := w.StopAccepting(); err != nil {
					t.Error(err)
				}
			})
			group.Go(func() {
				if err := w.closeWorker(); err != nil {
					t.Error(err)
				}
			})
		}
		close(l.release)
		group.Wait()
		if w.Start() == nil || p.closes != 0 || (network != net.Network_UDP && l.closes != 1) {
			t.Fatalf("%T restarted or violated resource ownership", w)
		}
	}
}

func TestWorkerFailureCounters(t *testing.T) {
	ctx, snapshot := WithDiagnostics(t.Context())
	for _, w := range []worker{
		&tcpWorker{ctx: ctx, proxy: new(countedInbound)},
		&udpWorker{ctx: ctx, address: net.LocalHostIP, proxy: (*countedInbound)(nil)},
		&dsWorker{ctx: ctx, proxy: new(countedInbound), address: net.AnyIP},
	} {
		if w.Start() == nil || w.closeWorker() != nil {
			t.Fatalf("%T did not reject missing configuration cleanly", w)
		}
	}
	var lifecycle workerLifecycle
	if err := lifecycle.start(ctx, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	failure := errors.New("close failed")
	for range 2 {
		if err := lifecycle.stop(ctx, func() error { return failure }); err != failure {
			t.Fatal("lost listener close error", err)
		}
	}
	if got := snapshot(); got != (DiagnosticSnapshot{WorkerStartErrors: 3, WorkerStarts: 1, WorkerStops: 1, WorkerStopErrors: 1}) {
		t.Fatalf("unexpected worker counts: %+v", got)
	}
}

type runnableInbound struct {
	countedInbound
	starts   int
	startErr error
}

func (p *runnableInbound) Start() error { p.starts++; return p.startErr }

func TestConcurrentInboundClose(t *testing.T) {
	protocol := new(runnableInbound)
	h := &AlwaysOnInboundHandler{proxy: protocol, workers: []worker{
		&udpWorker{proxy: protocol, address: net.LocalHostIP},
	}}
	if err := h.Start(); err != nil {
		t.Fatal(err)
	}
	standalone := &tcpWorker{proxy: new(countedInbound)}
	var group sync.WaitGroup
	for range 16 {
		group.Go(func() { _ = h.Start() })
		for _, fn := range []func() error{h.StopAccepting, h.Close, standalone.Close} {
			group.Go(func() {
				if err := fn(); err != nil {
					t.Error(err)
				}
			})
		}
	}
	group.Wait()
	if protocol.starts != 1 || protocol.closes != 1 || h.Start() == nil || standalone.proxy.(*countedInbound).closes != 1 {
		t.Fatal("concurrent lifecycle repeated start or protocol close")
	}
}

func TestHandlerRollsBackPartialStart(t *testing.T) {
	failed := &runnableInbound{startErr: errors.New("start failed")}
	if err := (&AlwaysOnInboundHandler{proxy: failed}).Start(); !errors.Is(err, failed.startErr) || failed.closes != 1 {
		t.Fatal("lost proxy startup error or cleanup", err)
	}
	p := new(countedInbound)
	first := &udpWorker{proxy: p, address: net.LocalHostIP}
	h := &AlwaysOnInboundHandler{proxy: p, workers: []worker{first, &tcpWorker{proxy: p}}}
	if h.Start() == nil || first.activeConn != nil || p.closes != 1 {
		t.Fatal("failed start must release prior worker and shared proxy")
	}
	if h.Close() != nil || p.closes != 1 {
		t.Fatal("rollback repeated proxy close")
	}
}

type failingProtocol struct{ countedInbound }

func (*failingProtocol) Process(context.Context, net.Network, stat.Connection, routing.Dispatcher) error {
	return errors.New("protocol failure")
}

type testConnection struct{ stat.Connection }

func (testConnection) LocalAddr() net.Addr  { return &net.TCPAddr{IP: net.LocalHostIP.IP()} }
func (testConnection) RemoteAddr() net.Addr { return &net.TCPAddr{IP: net.LocalHostIP.IP()} }
func (testConnection) Close() error         { return nil }

func TestWorkerProcessErrors(t *testing.T) {
	ctx, snapshot := WithDiagnostics(t.Context())
	p := new(failingProtocol)
	for _, parent := range []context.Context{nil, ctx} {
		(&tcpWorker{ctx: parent, proxy: p}).callback(testConnection{})
		(&dsWorker{ctx: parent, proxy: p}).callback(testConnection{})
	}
	if got := snapshot(); got != (DiagnosticSnapshot{ProcessErrors: 2}) {
		t.Fatalf("unexpected process counts: %+v", got)
	}
}
