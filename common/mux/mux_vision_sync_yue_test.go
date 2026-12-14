package mux_test

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/mux"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/pipe"
)

type nonThreadSafeDownlinkWriter struct {
	inFlight      atomic.Int32
	raceHit       atomic.Bool
	interruptedCh chan struct{}
	interruptOnce sync.Once
	writes        atomic.Int64
}

func (w *nonThreadSafeDownlinkWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	defer buf.ReleaseMulti(mb)
	if w.inFlight.Add(1) > 1 {
		w.raceHit.Store(true)
	}
	defer w.inFlight.Add(-1)
	w.writes.Add(1)
	return nil
}

func (w *nonThreadSafeDownlinkWriter) Interrupt() {
	w.interruptOnce.Do(func() {
		close(w.interruptedCh)
	})
}

type echoDispatcher struct{}

func (echoDispatcher) Type() interface{} { return nil }
func (echoDispatcher) Start() error      { return nil }
func (echoDispatcher) Close() error      { return nil }

func (echoDispatcher) Dispatch(ctx context.Context, dest net.Destination) (*transport.Link, error) {
	r, w := pipe.New(pipe.WithSizeLimit(64 * 1024))
	go func() {
		for range 8 {
			b := buf.New()
			_, _ = b.Write([]byte("downlink-response-chunk"))
			if err := w.WriteMultiBuffer(buf.MultiBuffer{b}); err != nil {
				return
			}
		}
		_ = w.Close()
	}()
	go func() {
		for {
			mb, err := r.ReadMultiBuffer()
			buf.ReleaseMulti(mb)
			if err != nil {
				return
			}
		}
	}()
	return &transport.Link{Reader: r, Writer: w}, nil
}

func (echoDispatcher) DispatchLink(ctx context.Context, dest net.Destination, link *transport.Link) error {
	return io.ErrClosedPipe
}

func TestServerWorkerSerializesConcurrentDownlinkWritesAndForwardsInterrupt(t *testing.T) {
	upR, upW := pipe.New(pipe.WithSizeLimit(256 * 1024))
	downR, downW := pipe.New(pipe.WithSizeLimit(256 * 1024))
	defer common.Interrupt(downR)
	defer downW.Close()
	downlink := &nonThreadSafeDownlinkWriter{interruptedCh: make(chan struct{})}

	srv, err := mux.NewServerWorker(context.Background(), echoDispatcher{}, &transport.Link{
		Reader: upR,
		Writer: downlink,
	})
	if err != nil {
		t.Fatalf("NewServerWorker: %v", err)
	}

	cli, err := mux.NewClientWorker(transport.Link{
		Reader: downR,
		Writer: upW,
	}, mux.ClientStrategy{MaxConcurrency: 32})
	if err != nil {
		t.Fatalf("NewClientWorker: %v", err)
	}

	var wg sync.WaitGroup
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, w := pipe.New(pipe.WithSizeLimit(32 * 1024))
			ctx := session.ContextWithOutbounds(context.Background(), []*session.Outbound{{
				Target: net.TCPDestination(net.LocalHostIP, 80),
			}})
			ok := cli.Dispatch(ctx, &transport.Link{Reader: r, Writer: w})
			if !ok {
				return
			}
			b := buf.New()
			_, _ = b.Write([]byte("ping"))
			_ = w.WriteMultiBuffer(buf.MultiBuffer{b})
			_ = w.Close()
			common.Interrupt(r)
		}()
	}
	wg.Wait()
	_ = upW.Close()
	<-srv.WaitClosed()

	if downlink.raceHit.Load() {
		t.Fatal("concurrent WriteMultiBuffer calls reached the underlying Vision/TLS writer simultaneously")
	}
	select {
	case <-downlink.interruptedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("ServerWorker closure did not forward Interrupt() through the synchronizing writer")
	}
	_ = cli.Close()
}
