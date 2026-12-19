package httpupgrade

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/tls"
)

const switching = "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n"

type wire struct {
	net.Conn
	data     io.Reader
	writeErr error
	closes   int
}

func (w *wire) Read(p []byte) (int, error) { return w.data.Read(p) }
func (w *wire) Write(p []byte) (int, error) {
	if w.writeErr != nil {
		return 0, w.writeErr
	}
	return len(p), nil
}
func (w *wire) Close() error                    { w.closes++; return nil }
func (w *wire) RemoteAddr() net.Addr            { return nil }
func (w *wire) SetReadDeadline(time.Time) error { return nil }

func TestUpgradePrefetch(t *testing.T) {
	SetDiagnosticsEnabled(true)
	defer SetDiagnosticsEnabled(false)
	before := Diagnostics()
	for _, size := range []int{0, 1} {
		w := &wire{data: strings.NewReader(switching + "abc")}
		c := &ConnRF{Conn: w, First: true, Req: &http.Request{Method: "GET"}}
		first := make([]byte, size)
		if n, err := c.Read(first); err != nil || n != size {
			t.Fatal("invalid initial read")
		}
		rest, err := io.ReadAll(c)
		if err != nil || string(first)+string(rest) != "abc" {
			t.Fatal("prefetched payload lost")
		}
		if _, err := c.Read(make([]byte, 1)); err != io.EOF {
			t.Fatal("missing EOF")
		}
		c.Close()
	}
	if Diagnostics().EOFCloses != before.EOFCloses+2 {
		t.Fatal("EOF not counted once per stream")
	}
}

func TestConcurrentFirstRead(t *testing.T) {
	w := &wire{data: io.MultiReader(strings.NewReader(switching), strings.NewReader("ab"))}
	c := &ConnRF{Conn: w, First: true, Req: &http.Request{Method: "GET"}}
	defer c.Close()
	var wg sync.WaitGroup
	var data [2]byte
	for i := range data {
		wg.Go(func() {
			if n, err := c.Read(data[i : i+1]); n != 1 || err != nil {
				t.Error("empty or failed read")
			}
		})
	}
	wg.Wait()
	if string(data[:]) != "ab" && string(data[:]) != "ba" {
		t.Fatal("concurrent readers lost data")
	}
}

func TestUpgradeRejectionSticky(t *testing.T) {
	SetDiagnosticsEnabled(true)
	defer SetDiagnosticsEnabled(false)
	before := Diagnostics()
	for _, reply := range []string{
		"HTTP/1.1 403 Forbidden\r\nContent-Length: 3\r\n\r\nbad",
		"HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\n\r\n",
		"invalid\r\n\r\n",
	} {
		w := &wire{data: io.MultiReader(strings.NewReader(reply), strings.NewReader("extra"))}
		c := &ConnRF{Conn: w, First: true, Req: &http.Request{Method: "GET"}}
		for range 2 {
			if n, err := c.Read(make([]byte, 1)); n != 0 || err == nil {
				t.Fatal("invalid response accepted")
			}
		}
		if w.closes != 1 {
			t.Fatal("failed connection was not closed once")
		}
	}
	got := Diagnostics()
	if got.HandshakeRejected != before.HandshakeRejected+2 || got.HandshakeOther != before.HandshakeOther+1 {
		t.Fatal("rejected response counted incorrectly")
	}
}

func TestUpgradeServerHeaderBoundary(t *testing.T) {
	const prefix = "GET / HTTP/1.1\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nX-Fill: "
	data := strings.Repeat("x", 16384)
	for _, size := range []int{len(prefix) + 5, 12288, 12289} {
		header := prefix + strings.Repeat("x", size-len(prefix)-4) + "\r\n\r\n"
		w := &wire{data: strings.NewReader(header + data)}
		conn, err := new(server).upgrade(w)
		if size > 12288 {
			if err == nil {
				t.Fatal("oversized header accepted")
			}
			continue
		}
		if err != nil {
			t.Fatal("valid header rejected")
		}
		b, err := io.ReadAll(conn)
		conn.Close()
		if err != nil || string(b) != data {
			t.Fatal("lost pipelined bytes or limited the stream")
		}
	}
}

func TestUpgradeCancellationAndOwnership(t *testing.T) {
	SetDiagnosticsEnabled(true)
	defer SetDiagnosticsEnabled(false)
	before := Diagnostics()
	settings := &internet.MemoryStreamConfig{ProtocolSettings: &Config{Host: "test.invalid"}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	local, peer := net.Pipe()
	defer peer.Close()
	done := make(chan error, 1)
	go func() {
		_, err := handshake(ctx, local, xnet.Destination{}, settings)
		done <- err
	}()
	if _, err := http.ReadRequest(bufio.NewReader(peer)); err != nil {
		t.Fatal("request not written")
	}
	cancel()
	if !errors.Is(<-done, context.Canceled) || Diagnostics().HandshakeCanceled != before.HandshakeCanceled+1 {
		t.Fatal("blocked handshake did not honor cancellation")
	}

	ctx, cancel = context.WithCancel(context.Background())
	w := &wire{data: strings.NewReader(switching + "x")}
	c, err := handshake(ctx, w, xnet.Destination{}, settings)
	cancel()
	if err != nil || w.closes != 0 {
		t.Fatal("successful dial lost ownership")
	}
	if n, err := c.Read(make([]byte, 1)); n != 1 || err != nil {
		t.Fatal("dial cancellation terminated stream")
	}
	c.Close()

	for _, secure := range []bool{false, true} {
		broken := &wire{writeErr: io.ErrClosedPipe}
		if secure {
			settings.SecuritySettings = &tls.Config{Fingerprint: "unsafe", ServerName: "test.invalid"}
		}
		if _, err := handshake(context.Background(), broken, xnet.TCPDestination(xnet.DomainAddress("test.invalid"), 443), settings); err == nil || broken.closes != 1 {
			t.Fatal("write failure leaked connection")
		}
	}
	if Diagnostics().Fallbacks != before.Fallbacks+1 {
		t.Fatal("TLS fallback not counted")
	}
}
