package outbound

import (
	"context"
	"errors"
	"io"
	stdnet "net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/transport/internet/stat"
)

type preDialer func(context.Context) (stat.Connection, error)

func (d preDialer) Dial(ctx context.Context, _ net.Destination) (stat.Connection, error) {
	return d(ctx)
}

func (preDialer) DestIpAddress() net.IP                                 { return nil }
func (preDialer) SetOutboundGateway(context.Context, *session.Outbound) {}

func TestPreconnectCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dest := net.TCPDestination(net.LocalHostIP, 443)
		h := &Handler{pre: newPreConnector(1), server: &protocol.ServerSpec{Destination: dest}}
		ctx, cancel := context.WithCancel(session.ContextWithOutbounds(t.Context(), []*session.Outbound{{Target: dest}}))
		defer cancel()

		// Hold the dial until after shutdown, simulating a late success.
		raw, peer := stdnet.Pipe()
		defer raw.Close()
		defer peer.Close()
		release := make(chan struct{})
		var dialCtx context.Context
		dial := preDialer(func(ctx context.Context) (stat.Connection, error) {
			dialCtx = ctx
			<-release
			return raw, nil
		})
		result := make(chan error, 1)
		go func() { result <- h.Process(ctx, nil, dial) }()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case err := <-result:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("Process error = %v, want canceled", err)
			}
		default:
			t.Error("Process still waiting after cancellation")
		}
		if dialCtx == nil || dialCtx.Err() != nil {
			t.Error("request cancellation should leave the shared dial running")
		}

		h.Close()
		synctest.Wait()
		if dialCtx == nil || dialCtx.Err() != context.Canceled {
			t.Error("handler shutdown did not cancel the dial")
		}
		close(release)
		synctest.Wait()
		peer.SetReadDeadline(time.Now().Add(time.Second))
		if _, err := peer.Read(make([]byte, 1)); err != io.EOF {
			t.Errorf("unclaimed connection still open: %v", err)
		}
	})
}

func TestPreconnectCloseUnblocksWaiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dest := net.TCPDestination(net.LocalHostIP, 443)
		h := &Handler{pre: newPreConnector(1), server: &protocol.ServerSpec{Destination: dest}}
		ctx := session.ContextWithOutbounds(t.Context(), []*session.Outbound{{Target: dest}})
		calls := 0
		dial := preDialer(func(ctx context.Context) (stat.Connection, error) {
			calls++
			<-ctx.Done()
			return nil, ctx.Err()
		})
		result := make(chan error, 1)
		go func() { result <- h.Process(ctx, nil, dial) }()
		synctest.Wait()
		h.Close()
		h.Close()
		if err := <-result; err == nil {
			t.Fatal("Process succeeded after shutdown")
		}
		synctest.Wait()
		if calls != 1 {
			t.Fatalf("got %d dial attempts, want 1", calls)
		}
	})
}

func TestPreconnectClosePreservesClaimedConn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &Handler{pre: newPreConnector(1)}
		raw, peer := stdnet.Pipe()
		defer peer.Close()
		var dialCtx context.Context
		dial := preDialer(func(ctx context.Context) (stat.Connection, error) {
			dialCtx = ctx
			return raw, nil
		})
		ready, err := h.pre.take(t.Context(), dial, net.TCPDestination(net.LocalHostIP, 443))
		if err != nil {
			t.Fatal(err)
		}
		defer ready.cancel()
		defer ready.Conn.Close()
		h.Close()
		synctest.Wait()
		if err := dialCtx.Err(); err != nil {
			t.Fatalf("claimed stream context was canceled: %v", err)
		}
		if err := ready.Conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
			t.Fatalf("claimed connection was closed: %v", err)
		}
	})
}

func TestProcessRejectsMissingTarget(t *testing.T) {
	for _, tc := range []struct {
		name      string
		outbounds []*session.Outbound
	}{
		{"missing outbound", nil},
		{"nil outbound", []*session.Outbound{nil}},
		{"empty target", []*session.Outbound{{}}},
		{"missing address", []*session.Outbound{{Target: net.TCPDestination(nil, 443)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := session.ContextWithOutbounds(t.Context(), tc.outbounds)
			if err := new(Handler).Process(ctx, nil, nil); err == nil {
				t.Error("Process accepted a missing target")
			}
		})
	}
}

func TestPreconnectDialPanicUnblocksWaiter(t *testing.T) {
	// The panic path uses the process-wide asynchronous logger.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	h := &Handler{pre: newPreConnector(1)}
	defer h.Close()
	dial := preDialer(func(context.Context) (stat.Connection, error) {
		panic("dial failed")
	})
	if _, err := h.pre.take(ctx, dial, net.TCPDestination(net.LocalHostIP, 443)); err == nil || ctx.Err() != nil {
		t.Fatalf("expected handler shutdown before timeout, got %v", err)
	}
}
