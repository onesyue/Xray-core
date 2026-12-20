package masque

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/splithttp"
	"github.com/xtls/xray-core/transport/internet/stat"
)

func newTestClient(newConn func(c *Client) splithttp.XmuxConn) *Client {
	c := &Client{ctx: context.Background()}
	c.xmux = splithttp.NewXmuxManager(&splithttp.XmuxConfig{
		MaxConnections: &splithttp.RangeConfig{From: 3, To: 3},
	}, func() splithttp.XmuxConn {
		return newConn(c)
	})
	return c
}

func TestGetTunnelFallsBack(t *testing.T) {
	refused := errors.New("refused")
	healthy := &tunnel{done: make(chan struct{})}
	dials := 0
	c := newTestClient(func(c *Client) splithttp.XmuxConn {
		if dials++; dials == 1 {
			return healthy
		}
		c.lastErr, c.lastErrAt = refused, time.Now()
		return failedTunnel(refused)
	})
	for i := 0; i < 5; i++ {
		if _, got, err := c.getTunnel(context.Background(), nil); err != nil || got != healthy {
			t.Fatalf("flow %d: got %p, %v instead of the healthy tunnel", i, got, err)
		}
	}
	if dials != 2 {
		t.Errorf("dialed %d times, a failed tunnel should not be retried within %v", dials, retryInterval)
	}
}

func TestGetTunnelFailsWithoutTunnels(t *testing.T) {
	refused := errors.New("refused")
	c := newTestClient(func(c *Client) splithttp.XmuxConn {
		c.lastErr, c.lastErrAt = refused, time.Now()
		return failedTunnel(refused)
	})
	for i := 0; i < 2; i++ {
		if _, _, err := c.getTunnel(context.Background(), nil); err != refused {
			t.Fatalf("flow %d: got %v instead of %v", i, err, refused)
		}
	}
}

func TestGetTunnelCanceledDuringDial(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	healthy := &tunnel{done: make(chan struct{})}
	c := newTestClient(func(*Client) splithttp.XmuxConn {
		cancel()
		return healthy
	})
	client, got, err := c.getTunnel(ctx, nil)
	if !errors.Is(err, context.Canceled) || client != nil || got != nil {
		t.Fatalf("getTunnel = (%p, %p, %v), want (nil, nil, canceled)", client, got, err)
	}
	shared := c.xmux.GetExistingXmuxClient(t.Context())
	if shared == nil || shared.XmuxConn != healthy || shared.Running.Load() != 0 {
		t.Fatal("canceled flow should leave the shared tunnel idle and reusable")
	}
}

type testPolicy struct{ policy.Manager }

func (testPolicy) Type() any { return policy.ManagerType() }

type waitingDialer struct {
	internet.Dialer
	started chan struct{}
}

func (d waitingDialer) Dial(ctx context.Context, _ net.Destination) (stat.Connection, error) {
	close(d.started)
	<-ctx.Done()
	return nil, ctx.Err()
}

func clientConfig() *ClientConfig {
	return &ClientConfig{Server: &protocol.ServerEndpoint{
		Address: net.NewIPOrDomain(net.LocalHostIP),
		Port:    443,
	}}
}

func TestClientMissingInputs(t *testing.T) {
	_, err := NewClient(t.Context(), nil)
	require.Error(t, err)
	_, err = NewClient(t.Context(), clientConfig())
	require.Error(t, err)
	_, err = NewClient(testTransportContext(t.Context(), new(core.Instance)), clientConfig())
	require.Error(t, err)
	var c Client
	for _, outbounds := range [][]*session.Outbound{nil, {nil}, {{Target: net.TCPDestination(nil, 443)}}} {
		ctx := session.ContextWithOutbounds(t.Context(), outbounds)
		require.Error(t, c.Process(ctx, nil, nil))
	}
	require.NoError(t, c.Close())
	require.NoError(t, c.Close())
}

func TestClientDiagnosticsDuringClose(t *testing.T) {
	instance := new(core.Instance)
	require.NoError(t, instance.AddFeature(testPolicy{}))
	ctx, snapshot := WithDiagnostics(testTransportContext(t.Context(), instance))
	c, err := NewClient(ctx, clientConfig())
	require.NoError(t, err)
	conn := new(stackConn)
	active := &tunnel{conn: conn, done: make(chan struct{}), onClose: c.removeTunnel}
	require.True(t, c.addTunnel(active))
	require.Equal(t, DiagnosticSnapshot{ActiveClientTunnels: 1}, snapshot())
	dialer := waitingDialer{started: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		_, _, err := c.getTunnel(ctx, dialer)
		done <- err
	}()
	select {
	case <-dialer.started:
	case <-time.After(3 * time.Second):
		t.Fatal("shared dial did not start")
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if err := c.Close(); err != nil {
				t.Error(err)
			}
			if err := active.Close(); err != nil {
				t.Error(err)
			}
			_ = snapshot()
		})
	}
	wg.Wait()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(3 * time.Second):
		t.Fatal("client close did not cancel the shared dial")
	}
	require.Equal(t, int32(1), conn.closed.Load())
	require.False(t, c.addTunnel(&tunnel{done: make(chan struct{})}))
	require.Equal(t, DiagnosticSnapshot{ClientDialErrors: 1}, snapshot())
}
