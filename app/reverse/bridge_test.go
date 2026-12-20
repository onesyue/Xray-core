package reverse

import (
	"context"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/pipe"
	"google.golang.org/protobuf/proto"
)

type bridgeDispatcher struct {
	routing.Dispatcher
	entered chan struct{}
}

func (d bridgeDispatcher) Dispatch(ctx context.Context, _ net.Destination) (*transport.Link, error) {
	if d.entered != nil {
		close(d.entered)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	r, _ := pipe.New()
	return &transport.Link{Reader: r, Writer: buf.Discard}, nil
}

func TestBridgeDiagnosticSnapshot(t *testing.T) {
	b := &Bridge{}
	r := &Reverse{bridges: []*Bridge{nil, b}}
	if r.DiagnosticSnapshot(true) != (BridgeSnapshot{}) || (*Reverse)(nil).DiagnosticSnapshot(true) != (BridgeSnapshot{}) {
		t.Fatal("missing bridges reported workers")
	}
	var workers []*BridgeWorker
	for _, state := range []Control_State{Control_ACTIVE, Control_DRAIN, Control_State(8), Control_DRAIN} {
		w, err := NewBridgeWorker("sample.invalid", "test", bridgeDispatcher{})
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		w.State = state
		workers = append(workers, w)
	}
	workers[3].Close()
	b.workers = append(workers, nil, &BridgeWorker{})
	if r.DiagnosticSnapshot(false) != (BridgeSnapshot{}) {
		t.Fatal("disabled snapshot returned counters")
	}
	want := BridgeSnapshot{Active: 1, Draining: 1, Unknown: 3, Closed: 1}
	for range 2 {
		if got := r.DiagnosticSnapshot(true); got != want {
			t.Fatalf("unexpected counts: %+v", got)
		}
	}
	if !workers[0].IsActive() || workers[1].IsActive() || workers[3].IsActive() || len(b.workers) != 6 {
		t.Fatal("snapshot changed worker state")
	}
}

type finalBatch struct{ data buf.MultiBuffer }

func (r finalBatch) ReadMultiBuffer() (buf.MultiBuffer, error) { return r.data, io.EOF }

func TestControlBatchRelease(t *testing.T) {
	frame, err := proto.Marshal(&Control{State: Control_DRAIN})
	if err != nil {
		t.Fatal(err)
	}
	mb := buf.MergeBytes(nil, frame)
	owned := mb[0]
	w := &BridgeWorker{}
	w.handleInternalConn(t.Context(), &transport.Link{Reader: finalBatch{mb}})
	if w.State != Control_DRAIN || owned.Len() != 0 {
		t.Fatal("final frame ignored or not released")
	}
	bad := buf.MergeBytes(nil, []byte{0xff})
	tail := buf.MergeBytes(nil, frame)
	first, last := bad[0], tail[0]
	w.State = Control_ACTIVE
	if w.applyControl(append(bad, tail...)) == nil || w.State != Control_ACTIVE || first.Len() != 0 || last.Len() != 0 {
		t.Fatal("malformed frame was accepted or retained buffers")
	}
}

func TestBridgeCancelInternalRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		r, w := pipe.New()
		defer w.Close()
		finished := make(chan struct{})
		go func() {
			new(BridgeWorker).handleInternalConn(ctx, &transport.Link{Reader: r})
			close(finished)
		}()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case <-finished:
		default:
			t.Fatal("cancel left control reader blocked")
		}
	})
}

func TestBridgeCloseDuringDispatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := bridgeDispatcher{entered: make(chan struct{})}
		b, err := NewBridge(&BridgeConfig{Tag: "sample", Domain: "sample.invalid"}, d)
		if err != nil {
			t.Fatal(err)
		}
		finished := make(chan struct{})
		go func() {
			_ = b.Start()
			close(finished)
		}()
		<-d.entered
		_ = b.Close()
		synctest.Wait()
		select {
		case <-finished:
		default:
			t.Fatal("close left bridge dispatch blocked")
		}
	})
}

func TestBridgeRetainsDrainingUntilClose(t *testing.T) {
	b, err := NewBridge(&BridgeConfig{Tag: "sample", Domain: "sample.invalid"}, bridgeDispatcher{})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	r := &Reverse{bridges: []*Bridge{b}}
	w := b.workers[0]
	frame, err := proto.Marshal(&Control{State: Control_DRAIN})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Go(func() { _ = w.applyControl(buf.MergeBytes(nil, frame)) })
	wg.Go(func() { _ = r.DiagnosticSnapshot(true); _ = w.IsActive() })
	wg.Wait()
	_ = b.monitor()
	if got := r.DiagnosticSnapshot(true); got != (BridgeSnapshot{Active: 1, Draining: 1}) {
		t.Fatalf("unexpected replacement counts: %+v", got)
	}
	_ = b.Close()
	if !w.Closed() || r.DiagnosticSnapshot(true) != (BridgeSnapshot{}) {
		t.Fatal("bridge kept workers after close")
	}
}

func TestBridgeDispatchCancellationClosesUplink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		link, err := new(BridgeWorker).Dispatch(ctx, net.UDPDestination(net.DomainAddress(internalDomain), 0))
		if err != nil {
			t.Fatal(err)
		}
		finished := make(chan error, 1)
		go func() {
			_, err := link.Reader.ReadMultiBuffer()
			finished <- err
		}()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case err := <-finished:
			if err == nil {
				t.Fatal("read succeeded on closed uplink")
			}
		default:
			t.Fatal("cancel left peer blocked")
		}
	})
}

func TestLateBridgeMonitorStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, err := NewBridge(&BridgeConfig{Tag: "sample", Domain: "sample.invalid"}, bridgeDispatcher{})
		if err != nil {
			t.Fatal(err)
		}
		_ = b.Close()
		calls := 0
		b.monitorTask.Execute = func() error { calls++; return b.monitor() }
		_ = b.monitorTask.Start()
		defer b.Close()
		<-time.After(2 * b.monitorTask.Interval)
		if calls != 1 {
			t.Fatal("task kept running after close")
		}
	})
}
