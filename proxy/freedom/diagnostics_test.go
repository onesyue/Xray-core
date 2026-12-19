package freedom

import (
	"context"
	"fmt"
	"io"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
)

func TestResolutionDiagnostics(t *testing.T) {
	want := SnapshotDiagnostics()
	for _, tc := range []struct {
		addr     net.Address
		strategy internet.DomainStrategy
		err      error
	}{
		{net.AnyIP, internet.DomainStrategy_AS_IS, context.Canceled},
		{net.DomainAddress("test.invalid"), internet.DomainStrategy_AS_IS, context.DeadlineExceeded},
		{net.DomainAddress("test.invalid"), internet.DomainStrategy_USE_IP, context.Canceled},
	} {
		h := newFreedomHandlerForTest(t, nil)
		h.resolveStrategy = tc.strategy
		ctx := freedomSessionCtx(context.Background(), "", net.TCPDestination(tc.addr, 80))
		d := &scriptedDialer{fn: func(int32, context.Context, net.Destination) (stat.Connection, error) {
			return nil, fmt.Errorf("dial: %w", tc.err)
		}}
		if h.Process(ctx, newClosedPipeLink(), d) == nil || d.calls.Load() != 1 {
			t.Fatal("unexpected dial result")
		}
	}
	want.DialAttempts += 3
	want.DialFailures += 3
	want.Canceled += 2
	want.Timeouts++
	want.AsIs++
	want.Literal++
	want.Deferred++
	// Exercise resolver outcomes without a live resolver or mutable DNS hooks.
	recordLookup(internet.DomainStrategy_USE_IP, nil)
	recordLookup(internet.DomainStrategy_USE_IP, io.ErrUnexpectedEOF)
	recordLookup(internet.DomainStrategy_FORCE_IP, io.ErrClosedPipe)
	want.Resolved++
	want.Fallback++
	want.ForcedFailure++
	want.EOFs++
	if SnapshotDiagnostics() != want {
		t.Fatal("incorrect dial or resolution counters")
	}
}

func TestConcurrentDiagnostics(t *testing.T) {
	want := SnapshotDiagnostics()
	const workers = 16
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			recordDial(fmt.Errorf("wrapped: %w", io.EOF))
			recordDial(nil)
			_ = SnapshotDiagnostics()
		})
	}
	wg.Wait()
	want.DialAttempts += workers * 2
	want.DialFailures += workers
	want.EOFs += workers
	if SnapshotDiagnostics() != want {
		t.Fatal("concurrent dial counters lost updates")
	}
}
