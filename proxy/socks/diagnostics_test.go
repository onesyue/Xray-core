package socks

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"testing/iotest"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
)

func TestHandshakeDiagnostics(t *testing.T) {
	want := SnapshotDiagnostics()
	s := &ServerSession{config: &ServerConfig{AuthType: AuthType_PASSWORD}}
	for _, input := range [][]byte{
		{socks4Version, cmdTCPConnect},
		{socks5Version, 1, authNotRequired},
		{socks5Version, 1, authPassword, 1, 1, 'x', 1, 'y'},
		{0, 0}, {socks5Version},
	} {
		if _, _, err := s.Handshake(bytes.NewReader(input), handshakeConn{}); err == nil {
			t.Fatal("invalid handshake accepted")
		}
	}
	req := &protocol.RequestHeader{Address: net.DomainAddress("test.invalid"), Port: 80}
	for _, input := range []io.Reader{
		bytes.NewReader([]byte{socks5Version, authNoMatchingMethod}),
		bytes.NewReader([]byte{socks5Version, authNotRequired, socks5Version, statusCmdNotSupport, 0}),
		iotest.ErrReader(fmt.Errorf("wrapped: %w", context.DeadlineExceeded)),
	} {
		if _, err := ClientHandshake(req, input, io.Discard); err == nil {
			t.Fatal("invalid server response accepted")
		}
	}
	want.Handshakes += 8
	want.HandshakeFailures += 8
	want.MethodRejects += 3
	want.AuthRejects++
	want.ProtocolRejects += 2
	want.EOFs++
	want.Timeouts++
	if SnapshotDiagnostics() != want {
		t.Fatal("incorrect SOCKS failure buckets")
	}
}

type cancelDialer struct {
	internet.Dialer
	cancel context.CancelFunc
}

func (d cancelDialer) Dial(context.Context, net.Destination) (stat.Connection, error) {
	d.cancel()
	return nil, fmt.Errorf("wrapped: %w", context.Canceled)
}

func TestDialDiagnostics(t *testing.T) {
	want := SnapshotDiagnostics()
	dest := net.TCPDestination(net.DomainAddress("test.invalid"), 80)
	ctx, cancel := context.WithCancel(session.ContextWithOutbounds(context.Background(), []*session.Outbound{{Target: dest}}))
	defer cancel()
	c := &Client{server: protocol.NewServerSpec(dest, nil)}
	if err := c.Process(ctx, &transport.Link{}, cancelDialer{cancel: cancel}); !errors.Is(err, context.Canceled) {
		t.Fatal("dial cancellation was lost")
	}
	want.DialAttempts++
	want.DialFailures++
	want.Canceled++
	if SnapshotDiagnostics() != want {
		t.Fatal("canceled dial must be counted once without a handshake")
	}
}

func TestConcurrentDiagnostics(t *testing.T) {
	want := SnapshotDiagnostics()
	const workers = 16
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			s := &ServerSession{config: &ServerConfig{}, address: net.AnyIP}
			input := []byte{socks5Version, 1, authNotRequired, socks5Version, cmdTCPConnect, 0, 3, 1, 'x', 0, 80}
			if _, _, err := s.Handshake(bytes.NewReader(input), handshakeConn{}); err != nil {
				t.Error("valid handshake failed")
			}
			_ = SnapshotDiagnostics()
		})
	}
	wg.Wait()
	want.Handshakes += workers
	if SnapshotDiagnostics() != want {
		t.Fatal("concurrent handshake counters lost updates")
	}
}
