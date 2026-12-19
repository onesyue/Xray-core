package http

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/net"
)

func TestNegotiatedTunnelAndConcurrentRead(t *testing.T) {
	ctx, snapshot := WithDiagnostics(context.Background())
	req, err := http.NewRequest(http.MethodConnect, "http://example.invalid/", nil)
	if err != nil {
		t.Fatal("request setup failed")
	}
	unsupported := &testConn{}
	if _, err := connectNegotiated(unsupported, "unsupported", net.Destination{}, req, nil, diagnosticsFrom(ctx)); err == nil || !unsupported.closed {
		t.Fatal("unsupported transport left open")
	}
	const payload = "abcdefghijklmnop"
	raw := &testConn{in: strings.NewReader("HTTP/1.1 200 OK\r\n\r\n" + payload)}
	conn, err := connectNegotiated(raw, "http/1.1", net.Destination{}, req, nil, diagnosticsFrom(ctx))
	if err != nil {
		t.Fatal("tunnel setup failed")
	}
	defer conn.Close()
	in := make(chan byte, len(payload))
	var wg sync.WaitGroup
	for range len(payload) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var p [1]byte
			if n, err := conn.Read(p[:]); n != 1 || err != nil {
				t.Error("missing byte")
				return
			}
			in <- p[0]
		}()
	}
	wg.Wait()
	close(in)
	seen := make(map[byte]int)
	for b := range in {
		seen[b]++
	}
	for i := range len(payload) {
		if seen[payload[i]] != 1 {
			t.Fatal("lost or duplicated prefix")
		}
	}
	if _, err := conn.Read(make([]byte, 1)); err != io.EOF {
		t.Fatal("underlying EOF lost")
	}
	if snapshot() != (DiagnosticSnapshot{HeadersAccepted: 1, AuthSkipped: 1}) {
		t.Fatal("missing CONNECT outcome")
	}
}

type trackedBody struct {
	io.Reader
	closed bool
}

func (b *trackedBody) Close() error { b.closed = true; return nil }

func TestHTTP2StreamCleanup(t *testing.T) {
	ctx, snapshot := WithDiagnostics(context.Background())
	for _, code := range []int{0, 407, 200} {
		raw := &testConn{}
		req := &http.Request{Header: make(http.Header)}
		body := &trackedBody{Reader: strings.NewReader("")}
		roundTrip := func(r *http.Request) (*http.Response, error) {
			if code == 0 {
				return nil, io.ErrUnexpectedEOF
			}
			if code == 200 {
				var p [1]byte
				if _, err := io.ReadFull(r.Body, p[:]); err != nil || p[0] != 'x' {
					t.Fatal("missing payload")
				}
			}
			return &http.Response{StatusCode: code, Body: body}, nil
		}
		conn, err := connectHTTP2(raw, roundTrip, req, []byte{'x'}, diagnosticsFrom(ctx))
		if code == 200 {
			if err != nil || conn == nil || body.closed {
				t.Fatal("stream closed prematurely")
			}
			conn.Close()
		} else if err == nil || conn != nil {
			t.Fatal("failed stream accepted")
		}
		if raw.closed || body.closed != (code != 0) {
			t.Fatal("wrong stream ownership")
		}
		if _, err := req.Body.Read(make([]byte, 1)); err != io.ErrClosedPipe && err != io.EOF {
			t.Fatal("request pipe still active")
		}
		req.Body.Close()
	}
	if snapshot() != (DiagnosticSnapshot{HeadersAccepted: 2, HeadersRejected: 1, AuthRejected: 1, AuthSkipped: 1}) {
		t.Fatal("incorrect tunnel totals")
	}
}
