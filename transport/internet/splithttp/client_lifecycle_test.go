package splithttp

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/xtls/xray-core/common/buf"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
)

type testTransport func(*http.Request) (*http.Response, error)

func (rt testTransport) RoundTrip(r *http.Request) (*http.Response, error) { return rt(r) }

type responseBody struct {
	io.Reader
	closes int
	closed chan struct{}
	err    error
}

func (r *responseBody) Close() error {
	r.closes++
	if r.closed != nil {
		close(r.closed)
	}
	return r.err
}

func testClient(rt testTransport) *DefaultDialerClient {
	return &DefaultDialerClient{client: &http.Client{Transport: rt}, transportConfig: &Config{}}
}

const streamURL = "https://test.invalid/"

func TestOpenStreamCancellation(t *testing.T) {
	SetDiagnosticsEnabled(true)
	defer SetDiagnosticsEnabled(false)
	before := Diagnostics()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		started := make(chan struct{})
		client := testClient(func(req *http.Request) (*http.Response, error) {
			close(started)
			<-req.Context().Done()
			return nil, req.Context().Err()
		})
		go func() { <-started; cancel() }()
		if _, _, _, err := client.OpenStream(ctx, streamURL, "", nil, false); !errors.Is(err, context.Canceled) {
			t.Fatal("canceled dial did not return cancellation")
		}
		synctest.Wait()
		if client.IsClosed() {
			t.Fatal("canceled request poisoned pooled client")
		}
	})
	if Diagnostics().HandshakeCanceled != before.HandshakeCanceled+1 {
		t.Fatal("cancellation counted incorrectly")
	}
}

func TestOpenStreamHandoff(t *testing.T) {
	for _, trace := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			body := &responseBody{Reader: strings.NewReader("frame")}
			local, peer := net.Pipe()
			defer local.Close()
			defer peer.Close()
			var requestCtx context.Context
			retry := make(chan struct{})
			client := testClient(func(req *http.Request) (*http.Response, error) {
				requestCtx = req.Context()
				if trace {
					hook := httptrace.ContextClientTrace(requestCtx)
					hook.GotConn(httptrace.GotConnInfo{Conn: local})
					<-retry
					hook.GotConn(httptrace.GotConnInfo{Conn: peer})
				}
				return &http.Response{StatusCode: 200, Body: body}, nil
			})
			rc, remote, _, err := client.OpenStream(ctx, streamURL, "", nil, false)
			if err != nil || (remote != nil) != trace {
				t.Fatal("incorrect connection result")
			}
			cancel()
			close(retry)
			got, err := io.ReadAll(rc)
			if err != nil || string(got) != "frame" || requestCtx.Err() != nil {
				t.Fatal("successful stream retained dial cancellation")
			}
			rc.Close()
			rc.Close()
			if requestCtx.Err() == nil || body.closes != 1 {
				t.Fatal("reader did not release request exactly once")
			}
		})
	}
}

func TestOpenStreamResponseOwnership(t *testing.T) {
	SetDiagnosticsEnabled(true)
	defer SetDiagnosticsEnabled(false)
	before := Diagnostics()
	for _, status := range []int{200, 403} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			body := &responseBody{Reader: strings.NewReader("ignored"), closed: make(chan struct{})}
			local, peer := net.Pipe()
			defer local.Close()
			defer peer.Close()
			release := make(chan struct{})
			client := testClient(func(req *http.Request) (*http.Response, error) {
				httptrace.ContextClientTrace(req.Context()).GotConn(httptrace.GotConnInfo{Conn: local})
				<-release
				return &http.Response{StatusCode: status, Body: body}, nil
			})
			rc, _, _, err := client.OpenStream(context.Background(), streamURL, "", nil, false)
			if err != nil {
				t.Fatal("dial failed")
			}
			if status == 200 {
				rc.Close()
			}
			close(release)
			<-body.closed
			if body.closes != 1 {
				t.Fatal("late or rejected body leaked")
			}
			if _, err := rc.Read(make([]byte, 1)); err != io.ErrClosedPipe {
				t.Fatal("released body still readable")
			}
		})
	}
	if Diagnostics().HandshakeRejected != before.HandshakeRejected+1 {
		t.Fatal("rejection not counted")
	}
}

type uploadSocket struct {
	net.Conn
	input    io.Reader
	writeErr error
	closes   int
}

func (c *uploadSocket) Read(b []byte) (int, error) { return c.input.Read(b) }
func (c *uploadSocket) Write(b []byte) (int, error) {
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	return len(b), nil
}
func (c *uploadSocket) Close() error { c.closes++; return nil }

func TestUploadConnectionFallback(t *testing.T) {
	SetDiagnosticsEnabled(true)
	defer SetDiagnosticsEnabled(false)
	before := Diagnostics()
	stale := &uploadSocket{writeErr: io.ErrClosedPipe}
	fresh := &uploadSocket{writeErr: io.ErrShortWrite}
	client := testClient(nil)
	client.httpVersion = "1.1"
	// sync.Pool may drop any Put, so inject the stale entry via New.
	var first sync.Once
	client.uploadRawPool = &sync.Pool{New: func() (v any) {
		first.Do(func() { v = NewH1Conn(stale) })
		return
	}}
	client.dialUploadConn = func(context.Context) (net.Conn, error) { return fresh, nil }
	err := client.PostPacket(context.Background(), streamURL, "session", "0", buf.MultiBuffer{buf.FromBytes([]byte("x"))})
	if !errors.Is(err, io.ErrShortWrite) || stale.closes != 1 || fresh.closes != 1 || Diagnostics().Fallbacks != before.Fallbacks+1 {
		t.Fatal("incorrect pooled retry or ownership")
	}
}

func TestUploadResponseFraming(t *testing.T) {
	for _, tc := range []struct {
		reply string
		valid bool
	}{
		{"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\na", true},
		{"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\na", false},
		{"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n", false},
		{"invalid\r\n\r\n", false},
	} {
		wire := &uploadSocket{input: strings.NewReader(tc.reply)}
		conn := NewH1Conn(wire)
		conn.UnreadedResponsesCount = 1
		reuse, err := conn.readResponse(&http.Request{Method: "POST"})
		if reuse != tc.valid || (err == nil) != tc.valid || (wire.closes == 0) != tc.valid {
			t.Fatal("invalid upload response disposition")
		}
	}
}

func TestSplitConnCloseAndEOF(t *testing.T) {
	SetDiagnosticsEnabled(true)
	defer SetDiagnosticsEnabled(false)
	before := Diagnostics()
	for _, writeErr := range []error{nil, io.ErrClosedPipe} {
		reader := &responseBody{Reader: strings.NewReader(""), err: io.ErrUnexpectedEOF}
		c := &splitConn{reader: reader, upload: &responseBody{}}
		c.writer = struct {
			io.Writer
			io.Closer
		}{io.Discard, &responseBody{err: writeErr}}
		for range 2 {
			if _, err := c.Read(make([]byte, 1)); err != io.EOF {
				t.Fatal("missing peer EOF")
			}
		}
		want := writeErr
		if want == nil {
			want = reader.err
		}
		if c.Close() != want || reader.closes != 1 || c.upload.(*responseBody).closes != 1 {
			t.Fatal("incorrect close propagation")
		}
	}
	if Diagnostics().EOFCloses != before.EOFCloses+2 {
		t.Fatal("duplicate stream EOF")
	}
}

func TestCanceledStreamClosesLateSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		body := &responseBody{Reader: strings.NewReader("")}
		client := testClient(func(req *http.Request) (*http.Response, error) {
			cancel()
			<-req.Context().Done()
			return &http.Response{StatusCode: 200, Body: body}, nil
		})
		if _, _, _, err := client.OpenStream(ctx, streamURL, "", nil, false); !errors.Is(err, context.Canceled) {
			t.Fatal("dial succeeded after cancellation")
		}
		synctest.Wait()
		if body.closes != 1 {
			t.Fatal("late success leaked after canceled dial")
		}
	})
}

func TestUploadSetupFailureReleasesDownload(t *testing.T) {
	settings := &internet.MemoryStreamConfig{ProtocolSettings: &Config{Mode: "stream-up"}}
	dest := xnet.TCPDestination(xnet.DomainAddress("test.invalid"), 80)
	body := &responseBody{Reader: strings.NewReader(""), closed: make(chan struct{})}
	client := testClient(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodGet {
			return &http.Response{StatusCode: 200, Body: body}, nil
		}
		req.Body.Close()
		return nil, io.ErrClosedPipe
	})
	manager := NewXmuxManagerFromConfig(nil, func() XmuxConn { return client })
	key := dialerConf{dest, settings}
	globalDialerAccess.Lock()
	if globalDialerMap == nil {
		globalDialerMap = make(map[dialerConf]*XmuxManager)
	}
	globalDialerMap[key] = manager
	globalDialerAccess.Unlock()
	defer func() { globalDialerAccess.Lock(); delete(globalDialerMap, key); globalDialerAccess.Unlock() }()
	if _, err := Dial(context.Background(), dest, settings); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal("failed upload reported as success")
	}
	<-body.closed
	if len(manager.xmuxClients) != 1 || manager.xmuxClients[0].Running.Load() != 0 {
		t.Fatal("failed dial retained a running stream")
	}
}
