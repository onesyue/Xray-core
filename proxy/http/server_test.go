package http

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
)

// A malformed upstream response containing a bare '\n' before the real
// status line used to crash readResponseAndHandle100Continue: the first
// ReadSlice('\n') returns fewer than 4 bytes, and slicing
// ResponseHeader1xx[len(ResponseHeader1xx)-4:] panicked with a negative
// index instead of returning an error.
func TestReadResponseAndHandle100ContinueDoesNotPanicOnEarlyNewline(t *testing.T) {
	payload := "X\nHTTP/1.1 100 Continue\r\n\r\n" + strings.Repeat("A", 40)
	r := bufio.NewReader(bytes.NewReader([]byte(payload)))
	req, err := http.NewRequest("GET", "http://example.com/", nil)
	if err != nil {
		t.Fatal(err)
	}

	// Must not panic; a parse error for the garbage trailing bytes is fine.
	_, _ = readResponseAndHandle100Continue(r, req, io.Discard)
}

func TestReadResponseAndHandle100ContinueForwardsAndParsesFinalResponse(t *testing.T) {
	payload := "HTTP/1.1 100 Continue\r\n\r\n" +
		"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello"
	r := bufio.NewReader(bytes.NewReader([]byte(payload)))
	req, err := http.NewRequest("GET", "http://example.com/", nil)
	if err != nil {
		t.Fatal(err)
	}

	var forwarded bytes.Buffer
	resp, err := readResponseAndHandle100Continue(r, req, &forwarded)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.StatusCode != 200 {
		t.Fatalf("expected status 200, got %d", resp.StatusCode)
	}
	if !strings.Contains(forwarded.String(), "100 Continue") {
		t.Fatalf("expected 1xx response to be forwarded, got %q", forwarded.String())
	}
}

const interim = "HTTP/1.1 100 Continue\r\n\r\n"
const finalResponse = "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx"

type gatedResponse struct {
	parts     []string
	forwarded *bytes.Buffer
	expected  string
}

func (r *gatedResponse) Read(p []byte) (int, error) {
	if len(r.parts) == 0 {
		return 0, io.EOF
	}
	if r.forwarded.String() != r.expected {
		return 0, io.ErrNoProgress
	}
	next := r.parts[0]
	r.parts = r.parts[1:]
	r.expected += next
	return copy(p, next), nil
}

func TestInterimBeforeNextRead(t *testing.T) {
	var out bytes.Buffer
	const hints = "HTTP/1.1  103 Early Hints\r\nX-Test: a\r\n\r\n"
	r := bufio.NewReader(&gatedResponse{parts: []string{interim, hints, finalResponse}, forwarded: &out})
	resp, err := readResponseAndHandle100Continue(r, nil, &out)
	if err != nil || resp.StatusCode != 200 || out.String() != interim+hints {
		t.Fatal("interim response delayed or lost")
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil || string(data) != "x" {
		t.Fatal("final body changed")
	}
}

type shortWriter struct{ err error }

func (w shortWriter) Write(p []byte) (int, error) { return len(p) - 1, w.err }

func TestInterimBoundaries(t *testing.T) {
	prefix := "HTTP/1.1 100 Continue\r\nX: "
	makeHeader := func(n int) string { return prefix + strings.Repeat("a", n-len(prefix)-4) + "\r\n\r\n" }
	for _, header := range []string{
		makeHeader(1024), makeHeader(1025),
		"HTTP/1.1 " + strings.Repeat(" ", 1015) + "100 Continue\r\n\r\n",
		"HTTP/1.1 1xx Bad\r\n\r\n",
		"HTTP/1.1 100 Continue\r\nmalformed\r\n\r\n",
		"HTTP/1.1 100 Continue\r\n",
	} {
		var out bytes.Buffer
		r := bufio.NewReader(strings.NewReader(header + finalResponse))
		resp, err := readResponseAndHandle100Continue(r, nil, &out)
		if len(header) == 1024 {
			if err != nil || out.String() != header || resp.StatusCode != 200 {
				t.Fatal("boundary rejected")
			}
			resp.Body.Close()
		} else if err == nil || out.Len() != 0 {
			t.Fatal("invalid interim response forwarded")
		}
	}
	for _, err := range []error{io.ErrClosedPipe, nil} {
		r := bufio.NewReader(strings.NewReader(interim + finalResponse))
		_, got := readResponseAndHandle100Continue(r, nil, shortWriter{err})
		if err == nil {
			err = io.ErrShortWrite
		}
		if !errors.Is(got, err) {
			t.Fatal("interim write failure ignored")
		}
	}
}

type testConn struct {
	net.Conn
	in     *strings.Reader
	out    bytes.Buffer
	closed bool
}

func (c *testConn) Read(p []byte) (int, error)      { return c.in.Read(p) }
func (c *testConn) Write(p []byte) (int, error)     { return c.out.Write(p) }
func (c *testConn) RemoteAddr() net.Addr            { return nil }
func (c *testConn) SetReadDeadline(time.Time) error { return nil }
func (c *testConn) Close() error                    { c.closed = true; return nil }

type testPolicy struct{ policy.Manager }

func (testPolicy) ForLevel(uint32) policy.Session { return policy.Session{} }

type testDispatcher struct {
	routing.Dispatcher
	response string
}

func (d testDispatcher) Dispatch(context.Context, net.Destination) (*transport.Link, error) {
	return &transport.Link{Reader: buf.NewReader(strings.NewReader(d.response)), Writer: buf.NewWriter(io.Discard)}, nil
}

type failedDownstream struct{ writes int }

func (w *failedDownstream) Write(p []byte) (int, error) {
	w.writes++
	return len(p) - 1, io.ErrClosedPipe
}

func TestInterimFailureStopsResponse(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "http://example.invalid/", nil)
	if err != nil {
		t.Fatal("request setup failed")
	}
	w := new(failedDownstream)
	s := &Server{config: &ServerConfig{}}
	err = s.handlePlainHTTP(context.Background(), req, w, net.Destination{}, testDispatcher{response: interim + finalResponse})
	if !errors.Is(err, io.ErrClosedPipe) || w.writes != 1 {
		t.Fatal("fallback appended to partial response")
	}
}

func TestHTTPDiagnosticsAndFallbackClose(t *testing.T) {
	ctx, snapshot := WithDiagnostics(context.Background())
	if diagnosticsFrom(context.Background()) != nil {
		t.Fatal("default enabled")
	}
	const request = "GET http://example.invalid/ HTTP/1.1\r\nProxy-Connection: keep-alive\r\n"
	s := &Server{config: &ServerConfig{Accounts: map[string]string{"a": "b"}}, policyManager: testPolicy{}}
	run := func(input string, status string) {
		t.Helper()
		c := &testConn{in: strings.NewReader(input)}
		err := s.Process(session.ContextWithInbound(ctx, &session.Inbound{}), net.Network_TCP, c, testDispatcher{response: "invalid\r\n"})
		if status == "" {
			if err == nil {
				t.Fatal("invalid header accepted")
			}
		} else if err != nil || !strings.HasPrefix(c.out.String(), "HTTP/1.1 "+status) {
			t.Fatal("unexpected response or attempted keep-alive after close")
		}
	}
	run("", "")
	run("bad\r\n\r\n", "")
	run(request+"\r\n", "407")
	copy := snapshot()
	copy.AuthRejected = 88
	run(request+"Proxy-Authorization: Basic "+base64.StdEncoding.EncodeToString([]byte("a:b"))+"\r\n\r\n", "503")
	s.config.Accounts = nil
	run(request+"\r\n", "503")
	want := DiagnosticSnapshot{AuthAccepted: 1, AuthRejected: 1, AuthSkipped: 1, HeadersAccepted: 3, HeadersRejected: 4, SessionsCompleted: 3, SessionsFailed: 1, SessionsEOF: 1}
	if got := snapshot(); got != want {
		t.Fatalf("unexpected counters %+v", got)
	}
}

func TestConcurrentHTTPSnapshots(t *testing.T) {
	ctx, snapshot := WithDiagnostics(context.Background())
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			child := session.ContextWithOutbounds(ctx, []*session.Outbound{{}})
			if new(Client).Process(child, nil, nil) == nil {
				t.Error("invalid target accepted")
			}
			_ = snapshot()
		}()
	}
	wg.Wait()
	if snapshot() != (DiagnosticSnapshot{SessionsFailed: 16}) {
		t.Fatal("lost outcomes")
	}
}
