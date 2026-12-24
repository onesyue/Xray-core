package masque

import (
	"context"
	"errors"
	"net/netip"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/proxy/wireguard"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/splithttp"
	"github.com/xtls/xray-core/transport/internet/stat"
	"github.com/xtls/xray-core/transport/pipe"
)

func TestClientRejectsInvalidFlowBeforeDial(t *testing.T) {
	c := newTestClient(func(*Client) splithttp.XmuxConn {
		t.Fatal("invalid flow dialed a tunnel")
		return nil
	})
	r, w := pipe.New()
	defer w.Close()
	link := &transport.Link{Reader: r, Writer: buf.Discard}
	valid := net.TCPDestination(net.LocalHostIP, 443)
	require.Error(t, c.Process(t.Context(), link, nil))
	require.Error(t, c.Process(session.ContextWithOutbounds(t.Context(), []*session.Outbound{nil}), link, nil))
	for _, test := range []struct {
		name   string
		target net.Destination
		link   *transport.Link
	}{
		{"missing address", net.TCPDestination(nil, 443), link},
		{"empty domain", net.UDPDestination(net.DomainAddress(""), 53), link},
		{"missing port", net.UDPDestination(net.LocalHostIP, 0), link},
		{"unsupported network", net.UnixDestination(net.DomainAddress("/tmp/test.sock")), link},
		{"missing link", valid, nil},
		{"missing reader", valid, &transport.Link{Writer: buf.Discard}},
		{"missing writer", valid, &transport.Link{Reader: r}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ob := &session.Outbound{Target: test.target}
			ctx := session.ContextWithOutbounds(t.Context(), []*session.Outbound{ob})
			require.Error(t, c.Process(ctx, test.link, nil))
			require.Empty(t, ob.Name)
			require.Zero(t, ob.CanSpliceCopy)
		})
	}
}

type emptyDialer struct {
	internet.Dialer
	conn stat.Connection
}

func (d emptyDialer) Dial(context.Context, net.Destination) (stat.Connection, error) {
	return d.conn, nil
}

func TestEstablishRejectsMissingConnection(t *testing.T) {
	c := &Client{ctx: t.Context(), server: &protocol.ServerSpec{}}
	_, err := c.establish(t.Context(), nil)
	require.Error(t, err)
	for _, conn := range []stat.Connection{nil, (*stat.CounterConnection)(nil), &stat.CounterConnection{}} {
		_, err = c.establish(t.Context(), emptyDialer{conn: conn})
		require.Error(t, err)
	}
	wrong := newFakeTunnelConn()
	_, err = c.establish(t.Context(), emptyDialer{conn: wrong})
	require.Error(t, err)
	require.True(t, wrong.isClosed())
}

func newTestClient(newConn func(c *Client) splithttp.XmuxConn) *Client {
	c := &Client{ctx: context.Background()}
	c.xmux = splithttp.NewXmuxManager(&splithttp.XmuxConfig{
		MaxConnections: &splithttp.RangeConfig{From: 3, To: 3},
	}, func() splithttp.XmuxConn {
		return newConn(c)
	})
	return c
}

type noHandshakePolicy struct{ policy.DefaultManager }

func (noHandshakePolicy) ForLevel(uint32) policy.Session {
	return policy.Session{Timeouts: policy.Timeout{ConnectionIdle: time.Minute}}
}

func TestFlowDialContextReleasedOnError(t *testing.T) {
	dev, stack, err := wireguard.CreateNetTUN([]netip.Addr{netip.MustParseAddr("192.0.2.1")}, nil, 1280, nil)
	require.NoError(t, err)
	defer dev.Close()
	var dialCtx context.Context
	refused := errors.New("refused")
	stack.DialContextTCPAddrPort = func(ctx context.Context, _ netip.AddrPort) (net.Conn, error) {
		dialCtx = ctx
		return nil, refused
	}
	shared := &tunnel{done: make(chan struct{}), tnet: stack}
	c := newTestClient(func(*Client) splithttp.XmuxConn { return shared })
	c.policyManager = noHandshakePolicy{}
	r, w := pipe.New()
	defer w.Close()
	ob := &session.Outbound{Target: net.TCPDestination(net.ParseAddress("192.0.2.2"), 443)}
	ctx := session.ContextWithOutbounds(t.Context(), []*session.Outbound{ob})
	err = c.Process(ctx, &transport.Link{Reader: r, Writer: buf.Discard}, nil)
	require.ErrorIs(t, err, refused)
	require.NotNil(t, dialCtx)
	require.ErrorIs(t, dialCtx.Err(), context.Canceled)
	require.NoError(t, ctx.Err())
	require.False(t, shared.IsClosed())
}

func TestDeviceReadFailureClosesTunnel(t *testing.T) {
	dev := &fakeDevice{reads: make(chan []byte)}
	conn := newFakeTunnelConn()
	tun := &tunnel{conn: conn, dev: dev, done: make(chan struct{})}
	defer tun.close()
	require.NoError(t, dev.Close())
	tun.writeToTunnel()
	require.True(t, tun.IsClosed())
	require.True(t, conn.isClosed())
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
