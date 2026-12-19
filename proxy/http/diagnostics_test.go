package http

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
)

type diagnosticConn struct {
	testConn
	input io.Reader
}

func (c *diagnosticConn) Read(p []byte) (int, error)    { return c.input.Read(p) }
func (*diagnosticConn) Write(p []byte) (int, error)     { return len(p), nil }
func (*diagnosticConn) SetReadDeadline(time.Time) error { return nil }

type diagnosticDialer struct {
	internet.Dialer
	response string
	err      error
}

func (d diagnosticDialer) Dial(context.Context, net.Destination) (stat.Connection, error) {
	if d.err != nil {
		return nil, d.err
	}
	return &diagnosticConn{input: strings.NewReader(d.response)}, nil
}

func TestTunnelDiagnostics(t *testing.T) {
	want := SnapshotDiagnostics()
	for _, d := range []diagnosticDialer{
		{err: fmt.Errorf("wrapped: %w", context.Canceled)},
		{response: "HTTP/1.1 407 Denied\r\nContent-Length: 0\r\n\r\n"},
		{response: "HTTP/1.1 403 Denied\r\nContent-Length: 0\r\n\r\n"},
		{},
	} {
		if _, err := setUpHTTPTunnel(context.Background(), net.Destination{}, "test.invalid:80", nil, d, nil, nil); err == nil {
			t.Fatal("failed tunnel accepted")
		}
	}
	want.DialAttempts += 4
	want.DialFailures++
	want.Canceled++
	want.Handshakes += 3
	want.HandshakeFailures += 3
	want.AuthRejects++
	want.ProtocolRejects++
	want.EOFs++
	if SnapshotDiagnostics() != want {
		t.Fatal("incorrect HTTP tunnel counters")
	}
}

type diagnosticPolicy struct{ policy.Manager }

func (diagnosticPolicy) ForLevel(uint32) policy.Session { return policy.SessionDefault() }

func TestInboundDiagnostics(t *testing.T) {
	want := SnapshotDiagnostics()
	s := &Server{config: &ServerConfig{Accounts: map[string]string{"": ""}}, policyManager: diagnosticPolicy{}}
	for _, tc := range []struct {
		input   io.Reader
		wantErr bool
	}{
		{strings.NewReader("CONNECT test.invalid:80 HTTP/1.1\r\nHost: test.invalid:80\r\n\r\n"), false},
		{iotest.ErrReader(fmt.Errorf("wrapped: %w", os.ErrDeadlineExceeded)), true},
		{strings.NewReader(""), true},
	} {
		ctx := session.ContextWithInbound(context.Background(), new(session.Inbound))
		err := s.Process(ctx, net.Network_TCP, &diagnosticConn{input: tc.input}, nil)
		if (err != nil) != tc.wantErr {
			t.Fatal("unexpected inbound result")
		}
	}
	want.Handshakes += 3
	want.HandshakeFailures += 3
	want.AuthRejects++
	want.Timeouts++
	want.EOFs++
	if SnapshotDiagnostics() != want {
		t.Fatal("incorrect HTTP inbound counters")
	}
}

func TestConcurrentDiagnostics(t *testing.T) {
	want := SnapshotDiagnostics()
	const workers = 16
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			d := diagnosticDialer{response: "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"}
			conn, err := setUpHTTPTunnel(context.Background(), net.Destination{}, "test.invalid:80", nil, d, nil, nil)
			if err != nil {
				t.Error("valid tunnel failed")
				return
			}
			conn.Close()
			_ = SnapshotDiagnostics()
		})
	}
	wg.Wait()
	want.Handshakes += workers
	want.DialAttempts += workers
	if SnapshotDiagnostics() != want {
		t.Fatal("concurrent tunnel counters lost updates")
	}
}
