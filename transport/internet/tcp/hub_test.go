package tcp

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
	"github.com/xtls/xray-core/transport/internet/tcp/diagnostics"
	"github.com/xtls/xray-core/transport/internet/tls"
)

type testListener struct {
	net.Listener
	first            net.Conn
	waiting, stopped chan struct{}
	closes           atomic.Int32
}

func (l *testListener) Accept() (net.Conn, error) {
	if l.first != nil {
		c := l.first
		l.first = nil
		return c, nil
	}
	select {
	case <-l.waiting:
		return nil, net.ErrClosed
	default:
		close(l.waiting)
		<-l.stopped
		return nil, syscall.ECONNRESET
	}
}

func (l *testListener) Close() error {
	if l.closes.Add(1) == 1 {
		close(l.stopped)
	}
	return syscall.EINVAL
}

func TestAcceptAndConcurrentClose(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	raw := &testListener{first: a, waiting: make(chan struct{}), stopped: make(chan struct{})}
	var counters diagnostics.Counters
	var cancels atomic.Int32
	accepted := make(chan stat.Connection, 1)
	l := &Listener{listener: raw, counters: &counters, cancelFallback: func() { cancels.Add(1) }, addConn: func(c stat.Connection) { accepted <- c }}
	exited := make(chan struct{})
	go func() { l.keepAccepting(); close(exited) }()
	<-raw.waiting
	conn := <-accepted
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			if !errors.Is(l.Close(), syscall.EINVAL) {
				t.Error("listener lost close result")
			}
			conn.Close()
		})
	}
	wg.Wait()
	<-exited
	if cancels.Load() != 1 || raw.closes.Load() != 1 || counters.Snapshot() != (diagnostics.Snapshot{Accepts: 1, Closes: 2}) {
		t.Fatal("listener shutdown repeated or counted as a failed accept")
	}
}

func TestHeaderFailureBeforeSocketCreation(t *testing.T) {
	var recorder diagnostics.Recorder
	ctx := diagnostics.WithRecorder(t.Context(), &recorder)
	settings := &internet.MemoryStreamConfig{ProtocolSettings: &Config{AcceptProxyProtocol: true, HeaderSettings: &serial.TypedMessage{Type: "invalid.header"}}}
	dest := xnet.DomainAddress("invalid.example")
	if conn, err := Dial(ctx, xnet.TCPDestination(dest, 1), settings); err == nil || conn != nil {
		t.Fatal("accepted invalid dial header")
	}
	if l, err := ListenTCP(ctx, dest, 1, settings, nil); err == nil || l != nil {
		t.Fatal("accepted invalid listener header")
	}
	if settings.SocketSettings != nil || recorder.TCP.Snapshot() != (diagnostics.Snapshot{}) {
		t.Fatal("mutated shared settings or attempted socket creation")
	}
}

func TestTLSHandshakeFailureClosesSocket(t *testing.T) {
	a, b := net.Pipe()
	b.Close()
	var c diagnostics.Counters
	settings := &internet.MemoryStreamConfig{SecurityType: "tls", SecuritySettings: &tls.Config{}}
	dest := xnet.TCPDestination(xnet.DomainAddress("example.invalid"), 443)
	conn, err := configureClient(context.Background(), dest, settings, c.Track(a), nil)
	if err == nil || conn != nil || c.Snapshot().Closes != 1 {
		t.Fatal("failed TLS setup retained socket")
	}
}

func TestDialCounters(t *testing.T) {
	l, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatal("local listener failed")
	}
	defer l.Close()
	var r diagnostics.Recorder
	ctx := diagnostics.WithRecorder(t.Context(), &r)
	dest := xnet.TCPDestination(xnet.LocalHostDomain, xnet.Port(l.Addr().(*net.TCPAddr).Port))
	conn, err := Dial(ctx, dest, &internet.MemoryStreamConfig{ProtocolSettings: &Config{}})
	if err != nil {
		t.Fatal("local dial failed")
	}
	conn.Close()
	conn.Close()
	if r.TCP.Snapshot() != (diagnostics.Snapshot{Dials: 1, Closes: 1}) {
		t.Fatal("socket dial or close counts incorrect")
	}
}
