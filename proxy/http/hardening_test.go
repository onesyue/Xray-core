package http

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/transport"
)

func TestMissingSession(t *testing.T) {
	for _, out := range [][]*session.Outbound{nil, {nil}, {{Target: net.Destination{Network: net.Network_TCP}}}} {
		ctx := session.ContextWithOutbounds(context.Background(), out)
		if new(Client).Process(ctx, nil, nil) == nil {
			t.Fatal("accepted missing target")
		}
	}
	if new(Server).Process(context.Background(), net.Network_TCP, nil, nil) == nil {
		t.Fatal("accepted missing inbound")
	}
}

func TestCanceledClient(t *testing.T) {
	dest := net.TCPDestination(net.DomainAddress("test.invalid"), 80)
	ctx, cancel := context.WithCancel(session.ContextWithOutbounds(context.Background(), []*session.Outbound{{Target: dest}}))
	cancel()
	c := &Client{server: protocol.NewServerSpec(dest, nil)}
	if err := c.Process(ctx, &transport.Link{}, nil); !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation must stop before dialing")
	}
}

type failedInterimWriter struct{ err error }

func (w failedInterimWriter) Write(p []byte) (int, error) { return len(p) - 1, w.err }

func TestInterimResponseWriteFailure(t *testing.T) {
	const final = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"
	for _, tc := range []struct{ writeErr, want error }{{nil, io.ErrShortWrite}, {io.ErrClosedPipe, io.ErrClosedPipe}} {
		r := bufio.NewReader(strings.NewReader("HTTP/1.1 100 Continue\r\n\r\n" + final))
		resp, err := readResponseAndHandle100Continue(r, &http.Request{}, failedInterimWriter{tc.writeErr})
		if resp != nil || !errors.Is(err, tc.want) || r.Buffered() != len(final) {
			t.Fatal("interim write failure must stop before reading the final response")
		}
	}
}

type testConn struct {
	net.Conn
	closed int
}

func (c *testConn) Close() error {
	c.closed++
	return nil
}

type testRoundTrip func(*http.Request) (*http.Response, error)

func (f testRoundTrip) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestHTTP2PayloadOwnership(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		want   error
	}{{"roundtrip", 0, io.EOF}, {"canceled", 0, context.Canceled}, {"rejected", 407, nil}, {"write", 200, io.ErrClosedPipe}, {"success", 200, nil}} {
		t.Run(tc.name, func(t *testing.T) {
			raw, body := new(testConn), new(testConn)
			rt := testRoundTrip(func(req *http.Request) (*http.Response, error) {
				if tc.status == 0 {
					return nil, tc.want
				}
				if tc.status == http.StatusOK {
					if tc.want == nil {
						var payload [1]byte
						if _, err := io.ReadFull(req.Body, payload[:]); err != nil || payload[0] != 42 {
							t.Fatal("missing first payload")
						}
					} else {
						req.Body.Close()
					}
				}
				return &http.Response{StatusCode: tc.status, Body: body}, nil
			})
			req := &http.Request{}
			c, err := connectHTTP2(raw, rt, req, []byte{42})
			if tc.status == http.StatusOK && tc.want == nil {
				if err != nil || c == nil || raw.closed != 0 || body.closed != 0 {
					t.Fatal("successful tunnel closed prematurely")
				}
				c.Close()
				if body.closed != 1 || raw.closed != 0 {
					t.Fatal("stream close must keep the shared connection")
				}
				return
			}
			if c != nil || err == nil || (tc.want != nil && !errors.Is(err, tc.want)) || raw.closed != 0 {
				t.Fatal("stream failure must preserve the shared connection and the original error")
			}
			if tc.status != 0 && body.closed != 1 {
				t.Fatal("response body leaked")
			}
		})
	}
}

func TestUnsupportedProtocolClosesConnection(t *testing.T) {
	raw := new(testConn)
	if _, err := connectTunnel(raw, "unknown", net.Destination{}, nil, nil); err == nil || raw.closed != 1 {
		t.Fatal("unsupported protocol must close the connection")
	}
}

func TestHTTP2ServerFirst(t *testing.T) {
	raw, body := new(testConn), new(testConn)
	rt := testRoundTrip(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: body}, nil
	})
	c, err := connectHTTP2(raw, rt, &http.Request{}, nil)
	if err != nil {
		t.Fatal("server-first tunnel must not require a request body read")
	}
	c.Close()
	if raw.closed != 0 || body.closed != 1 {
		t.Fatal("incorrect server-first stream cleanup")
	}
}

type failedH2Conn struct{ testConn }

func (*failedH2Conn) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestHTTP2NewConnectionFailure(t *testing.T) {
	raw := new(failedH2Conn)
	c, err := connectTunnel(raw, "h2", net.Destination{}, &http.Request{}, nil)
	if err == nil || c != nil || raw.closed == 0 {
		t.Fatal("failed new connection must be closed before caching")
	}
}

// Track child cancellation through context's AfterFunc hook, without waiting
// for a real inactivity deadline.
type trackedParent struct {
	context.Context
	done    chan struct{}
	pending atomic.Int32
}

func (p *trackedParent) Done() <-chan struct{} { return p.done }

func (p *trackedParent) AfterFunc(func()) func() bool {
	p.pending.Add(1)
	return func() bool {
		p.pending.Add(-1)
		return true
	}
}

func TestReleaseSessionTimer(t *testing.T) {
	parent := &trackedParent{Context: context.Background(), done: make(chan struct{})}
	dest := net.TCPDestination(net.DomainAddress("test.invalid"), 80)

	parent.Context = session.ContextWithOutbounds(parent.Context, []*session.Outbound{{Target: dest}})
	c := &Client{server: protocol.NewServerSpec(dest, nil), policyManager: diagnosticPolicy{}}
	link := &transport.Link{Reader: &buf.SingleReader{Reader: strings.NewReader("")}, Writer: buf.Discard}
	err := c.Process(parent, link, diagnosticDialer{response: "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"})

	if err != nil {
		t.Fatal("synthetic session failed")
	}
	if parent.pending.Load() != 0 {
		t.Fatal("completed session retained its cancellation hook")
	}
}
