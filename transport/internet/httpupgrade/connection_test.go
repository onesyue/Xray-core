package httpupgrade

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
)

const (
	response = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n"
	request  = "GET / HTTP/1.1\r\nHost: example.invalid\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
)

type memoryConn struct {
	net.Conn
	input  *strings.Reader
	closes int
}

func (c *memoryConn) Read(b []byte) (int, error)    { return c.input.Read(b) }
func (*memoryConn) Write(b []byte) (int, error)     { return len(b), nil }
func (*memoryConn) SetReadDeadline(time.Time) error { return nil }
func (*memoryConn) RemoteAddr() net.Addr            { return nil }
func (c *memoryConn) Close() error                  { c.closes++; return nil }

func TestClientUpgradePrefix(t *testing.T) {
	const data = "payload-after-headers"
	for _, tc := range []struct {
		name string
		size int
	}{{"handshake", 0}, {"short", 1}} {
		t.Run(tc.name, func(t *testing.T) {
			c := &ConnRF{Conn: &memoryConn{input: strings.NewReader(response + data)}, First: true}
			head := make([]byte, tc.size)
			if n, err := c.Read(head); err != nil || n != tc.size || string(head) != data[:n] {
				t.Fatal("bad prefix")
			}
			b, err := io.ReadAll(c)
			if err != nil || string(b) != data[tc.size:] {
				t.Fatal("lost buffered data")
			}
		})
	}
}

func TestClientRejectsInvalidUpgradePermanently(t *testing.T) {
	c := &ConnRF{Conn: &memoryConn{input: strings.NewReader("HTTP/1.1 200 OK\r\n\r\n" + strings.Repeat("x", 8192))}, First: true}
	for range 2 {
		if n, err := c.Read(make([]byte, 1)); n != 0 || err == nil || err == io.EOF {
			t.Fatal("invalid handshake allowed a read")
		}
	}
}

func TestServerUpgradePrefixAndHeaderLimit(t *testing.T) {
	s := new(server)
	data := strings.Repeat("ab", 12288)
	c, err := s.upgrade(&memoryConn{input: strings.NewReader(request + "\r\n" + data)})
	if err != nil {
		t.Fatal("valid upgrade failed")
	}
	b, err := io.ReadAll(c)
	if err != nil || !bytes.Equal(b, []byte(data)) {
		t.Error("lost buffered or trailing data")
	}
	if _, err := s.upgrade(&memoryConn{input: strings.NewReader(request + "X-Large: " + data + "\r\n\r\n")}); err == nil {
		t.Error("oversized headers accepted")
	}
}

func clientSettings() *internet.MemoryStreamConfig {
	return &internet.MemoryStreamConfig{ProtocolSettings: &Config{Host: "example.invalid"}}
}

func TestCancelPendingUpgrade(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	conn, peer := net.Pipe()
	defer peer.Close()
	defer conn.Close()
	result := make(chan error, 1)
	go func() {
		_, err := clientUpgrade(ctx, conn, xnet.Destination{}, clientSettings())
		result <- err
	}()
	if _, err := http.ReadRequest(bufio.NewReader(peer)); err != nil {
		t.Fatal("request failed")
	}
	cancel()
	if err := <-result; err != context.Canceled {
		t.Fatal("blocked handshake not canceled")
	}
	if _, err := peer.Read(make([]byte, 1)); err != io.EOF {
		t.Fatal("canceled socket still open")
	}
}

func TestUpgradeHandoff(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	raw := &memoryConn{input: strings.NewReader(response + "xy")}
	conn, err := clientUpgrade(ctx, raw, xnet.Destination{}, clientSettings())
	if err != nil {
		t.Fatal("handshake failed")
	}
	cancel()
	var wg sync.WaitGroup
	result := make(chan byte, 2)
	for range 2 {
		wg.Go(func() {
			var b [1]byte
			if n, err := conn.Read(b[:]); err != nil || n != 1 {
				t.Error("missing payload")
			}
			result <- b[0]
		})
	}
	wg.Wait()
	if <-result+<-result != 'x'+'y' || raw.closes != 0 {
		t.Fatal("handoff lost data or closed the socket")
	}
	for range 4 {
		wg.Go(func() { conn.Close() })
	}
	wg.Wait()
	if raw.closes != 1 {
		t.Fatal("close was not idempotent")
	}
}

type failedConn struct {
	memoryConn
	err error
}

func (c *failedConn) Write([]byte) (int, error) { return 0, c.err }

func TestUpgradeDiagnostics(t *testing.T) {
	s := &server{addConn: func(c stat.Connection) { c.Close(); c.Close() }}
	s.Handle(&memoryConn{input: strings.NewReader(request + "\r\n")})
	if DiagnosticsSnapshot() != (Diagnostics{}) {
		t.Fatal("counting by default")
	}
	SetDiagnosticsEnabled(true)
	defer SetDiagnosticsEnabled(false)
	s.Handle(&memoryConn{input: strings.NewReader(request + "\r\n")})
	settings := clientSettings()
	settings.ProtocolSettings.(*Config).Ed = 1
	raw := &memoryConn{input: strings.NewReader(response + "x")}
	conn, err := clientUpgrade(t.Context(), raw, xnet.Destination{}, settings)
	if err != nil {
		t.Fatal("deferred handshake failed")
	}
	first := DiagnosticsSnapshot()
	if first.Opened != 1 {
		t.Fatal("unverified stream counted")
	}
	first.Opened++
	SetDiagnosticsEnabled(true)
	if _, err := conn.Read(make([]byte, 1)); err != nil {
		t.Fatal("handshake failed")
	}
	conn.Close()
	for _, e := range []error{context.DeadlineExceeded, syscall.ECONNRESET} {
		f := &failedConn{err: e}
		if _, err := clientUpgrade(t.Context(), f, xnet.Destination{}, clientSettings()); err == nil || f.closes != 1 {
			t.Fatal("failed write leaked socket")
		}
	}
	bad := &memoryConn{input: strings.NewReader("invalid\r\n")}
	if _, err := clientUpgrade(t.Context(), bad, xnet.Destination{}, clientSettings()); err == nil || bad.closes != 1 {
		t.Fatal("invalid response leaked socket")
	}
	want := Diagnostics{Enabled: true, Opened: 2, SetupFailures: 3, Timeouts: 1, Closes: 2, Resets: 1}
	if got := DiagnosticsSnapshot(); got != want {
		t.Fatalf("unexpected counters %+v", got)
	}
	SetDiagnosticsEnabled(false)
	if DiagnosticsSnapshot() != (Diagnostics{}) {
		t.Fatal("disable retained counters")
	}
}

func TestClosedUpgradeDiscardsPrefix(t *testing.T) {
	c := &ConnRF{Conn: &memoryConn{input: strings.NewReader(response + "xy")}, First: true}
	var b [1]byte
	if n, err := c.Read(b[:]); n != 1 || err != nil || b[0] != 'x' {
		t.Fatal("missing prefix")
	}
	c.Close()
	if n, err := c.Read(b[:]); n != 0 || err == nil {
		t.Fatal("read buffered data after close")
	}
}
