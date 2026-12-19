package websocket

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
	"github.com/xtls/xray-core/transport/internet/tcp/diagnostics"
)

type finalReader struct{}

func (finalReader) Read(p []byte) (int, error) { return copy(p, "tail"), io.EOF }

func TestFinalFrameBytes(t *testing.T) {
	c := &connection{reader: finalReader{}}
	var b [4]byte
	n, err := c.Read(b[:])
	if err != nil || n != 4 || string(b[:]) != "tail" || c.reader != nil {
		t.Fatal("lost final bytes")
	}
}

func TestEarlyDataHeader(t *testing.T) {
	for _, tc := range []struct{ name, encoded, want string }{
		{"raw", "YQ", "a"}, {"padded", "YQ==", "a"}, {"standard", "+/8=", "\xfb\xff"}, {"url", "-_8", "\xfb\xff"},
		{"embedded padding", "Y=Q=", ""}, {"partial", "YWJj!", ""}, {"multiple", "YQ,YQ", ""}, {"empty", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if string(decodeEarlyData(tc.encoded)) != tc.want {
				t.Fatal("invalid early data boundary")
			}
		})
	}
}

type stoppedListener struct {
	net.Listener
	closes atomic.Int32
}

func (*stoppedListener) Accept() (net.Conn, error) { return nil, net.ErrClosed }
func (s *stoppedListener) Close() error            { s.closes.Add(1); return nil }

func TestServerAndExternalClose(t *testing.T) {
	raw := new(stoppedListener)
	l := &Listener{listener: raw}
	_ = l.server.Serve(serverListener{l})
	l.Close()
	if raw.closes.Load() != 1 {
		t.Fatal("server closed listener twice")
	}
}

func TestWebSocketEvents(t *testing.T) {
	var r diagnostics.Recorder
	ctx := diagnostics.WithRecorder(t.Context(), &r)
	accepted := make(chan stat.Connection, 1)
	config := &Config{Ed: 3, HeartbeatPeriod: 60}
	l := &Listener{config: config, counters: &r.WebSocket, addConn: func(c stat.Connection) { accepted <- c }}
	server := httptest.NewServer(&requestHandler{path: "/", ln: l})
	defer server.Close()
	port := xnet.Port(server.Listener.Addr().(*net.TCPAddr).Port)
	client, err := Dial(ctx, xnet.TCPDestination(xnet.LocalHostDomain, port), &internet.MemoryStreamConfig{ProtocolSettings: config})
	if err != nil {
		t.Fatal("deferred dial failed")
	}
	defer client.Close()
	if r.WebSocket.Snapshot() != (diagnostics.Snapshot{}) {
		t.Fatal("counted dial before first write")
	}
	if _, err = client.Write([]byte("abc")); err != nil {
		t.Fatal("upgrade failed")
	}
	peer := <-accepted
	defer peer.Close()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if _, err := client.Write([]byte("z")); err != nil {
				t.Error("concurrent write failed")
			}
		})
		wg.Go(func() {
			if err := client.SetWriteDeadline(time.Time{}); err != nil {
				t.Error("concurrent deadline failed")
			}
		})
	}
	wg.Wait()
	got := make([]byte, 11)
	if _, err := io.ReadFull(peer, got); err != nil || string(got) != "abczzzzzzzz" {
		t.Fatal("frame boundary changed")
	}
	for range 8 {
		wg.Go(func() { peer.Close() })
		wg.Go(func() { client.Close() })
	}
	wg.Wait()
	if r.WebSocket.Snapshot() != (diagnostics.Snapshot{Dials: 1, Accepts: 1, Closes: 2}) {
		t.Fatal("unexpected WebSocket counters")
	}
}

func TestCancelDuringHTTPUpgrade(t *testing.T) {
	started := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		close(started)
		<-req.Context().Done()
	}))
	defer server.Close()
	port := xnet.Port(server.Listener.Addr().(*net.TCPAddr).Port)
	var r diagnostics.Recorder
	ctx, cancel := context.WithCancel(diagnostics.WithRecorder(t.Context(), &r))
	defer cancel()
	result := make(chan error, 1)
	go func() {
		conn, err := Dial(ctx, xnet.TCPDestination(xnet.LocalHostDomain, port), &internet.MemoryStreamConfig{ProtocolSettings: &Config{}})
		if conn != nil {
			conn.Close()
		}
		result <- err
	}()
	select {
	case <-started:
		cancel()
	case <-result:
		t.Fatal("dial returned before upgrade")
	}
	if !errors.Is(<-result, context.Canceled) || r.WebSocket.Snapshot() != (diagnostics.Snapshot{DialErrors: 1}) {
		t.Fatal("canceled upgrade was not reported as a canceled dial")
	}
}
