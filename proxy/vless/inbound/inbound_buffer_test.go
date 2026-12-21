package inbound

import (
	"bytes"
	"context"
	"io"
	"net"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/log"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/common/uuid"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/proxy/vless"
	"github.com/xtls/xray-core/proxy/vless/encoding"
	"github.com/xtls/xray-core/transport"
)

type captureDispatcher struct {
	onDispatch func(ctx context.Context, dest xnet.Destination, link *transport.Link) error
}

func (d *captureDispatcher) Type() interface{} { return nil }
func (d *captureDispatcher) Start() error      { return nil }
func (d *captureDispatcher) Close() error      { return nil }

func (d *captureDispatcher) Dispatch(context.Context, xnet.Destination) (*transport.Link, error) {
	return nil, io.ErrClosedPipe
}

func (d *captureDispatcher) DispatchLink(ctx context.Context, dest xnet.Destination, link *transport.Link) error {
	if d.onDispatch != nil {
		return d.onDispatch(ctx, dest, link)
	}
	return nil
}

type sliceConn struct {
	data    []byte
	offset  int
	written int
}

func (c *sliceConn) reset(data []byte) {
	c.data = data
	c.offset = 0
	c.written = 0
}

func (c *sliceConn) Read(p []byte) (int, error) {
	if c.offset >= len(c.data) {
		return 0, io.EOF
	}
	n := copy(p, c.data[c.offset:])
	c.offset += n
	if c.offset >= len(c.data) {
		return n, io.EOF
	}
	return n, nil
}

func (c *sliceConn) Write(p []byte) (int, error) {
	c.written += len(p)
	return len(p), nil
}

func (c *sliceConn) Close() error        { return nil }
func (c *sliceConn) LocalAddr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 443} }
func (c *sliceConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 54321}
}
func (c *sliceConn) SetDeadline(time.Time) error      { return nil }
func (c *sliceConn) SetReadDeadline(time.Time) error  { return nil }
func (c *sliceConn) SetWriteDeadline(time.Time) error { return nil }

func newTestVLESSUser(t testing.TB, flow string) (*protocol.MemoryUser, *vless.MemoryValidator) {
	t.Helper()
	id := uuid.New()
	user := &protocol.MemoryUser{
		Email: "bench@yue.to",
		Account: &vless.MemoryAccount{
			ID:   protocol.NewID(id),
			Flow: flow,
		},
	}
	validator := new(vless.MemoryValidator)
	if err := validator.Add(user); err != nil {
		t.Fatalf("validator.Add: %v", err)
	}
	return user, validator
}

func buildVLESSWireFrame(t testing.TB, user *protocol.MemoryUser, cmd protocol.RequestCommand, flow string, payload []byte) []byte {
	t.Helper()
	var wire bytes.Buffer
	req := &protocol.RequestHeader{
		Version: encoding.Version,
		User:    user,
		Command: cmd,
		Address: xnet.LocalHostIP,
		Port:    xnet.Port(443),
	}
	if err := encoding.EncodeRequestHeader(&wire, req, &encoding.Addons{Flow: flow}); err != nil {
		t.Fatalf("EncodeRequestHeader: %v", err)
	}
	if len(payload) > 0 {
		_, _ = wire.Write(payload)
	}
	return wire.Bytes()
}

func drainLinkToBytes(link *transport.Link) ([]byte, error) {
	var out []byte
	for {
		mb, err := link.Reader.ReadMultiBuffer()
		if !mb.IsEmpty() {
			chunk := make([]byte, mb.Len())
			mb.Copy(chunk)
			out = append(out, chunk...)
		}
		buf.ReleaseMulti(mb)
		if err != nil {
			if err == io.EOF {
				return out, nil
			}
			return out, err
		}
	}
}

func TestInboundProcessNormalDecodeAndFallbackLifecycle(t *testing.T) {
	user, validator := newTestVLESSUser(t, "")
	h := &Handler{
		policyManager: policy.DefaultManager{},
		validator:     validator,
	}

	payload := []byte("hello-pooled-vless-inbound-payload")
	frame := buildVLESSWireFrame(t, user, protocol.RequestCommandTCP, "", payload)

	// 1. Single-read header + trailing payload (first buffer carried through BufferedReader).
	t.Run("header_with_payload", func(t *testing.T) {
		conn := &sliceConn{}
		conn.reset(frame)
		var got []byte
		disp := &captureDispatcher{
			onDispatch: func(_ context.Context, dest xnet.Destination, link *transport.Link) error {
				if dest.Port != 443 {
					t.Fatalf("dest.Port = %v, want 443", dest.Port)
				}
				var err error
				got, err = drainLinkToBytes(link)
				if err != nil {
					return err
				}
				return link.Writer.WriteMultiBuffer(buf.MergeBytes(nil, []byte("pong")))
			},
		}
		ctx := session.ContextWithInbound(context.Background(), &session.Inbound{})
		if err := h.Process(ctx, xnet.Network_TCP, conn, disp); err != nil {
			t.Fatalf("Process failed: %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("payload mismatch: got %q, want %q", got, payload)
		}
		if conn.written == 0 {
			t.Fatal("expected response header + payload to be written")
		}
	})

	// 2. Exact header-only read (first buffer drained and released inside DecodeRequestHeader).
	t.Run("header_only_first_read", func(t *testing.T) {
		headerOnly := buildVLESSWireFrame(t, user, protocol.RequestCommandTCP, "", nil)
		c1, c2 := net.Pipe()
		defer c1.Close()
		defer c2.Close()

		go func() {
			_, _ = c2.Write(headerOnly)
			time.Sleep(5 * time.Millisecond)
			_, _ = c2.Write(payload)
			_ = c2.Close()
		}()

		var got []byte
		disp := &captureDispatcher{
			onDispatch: func(_ context.Context, _ xnet.Destination, link *transport.Link) error {
				var err error
				got, err = drainLinkToBytes(link)
				return err
			},
		}
		ctx := session.ContextWithInbound(context.Background(), &session.Inbound{})
		if err := h.Process(ctx, xnet.Network_TCP, c1, disp); err != nil {
			t.Fatalf("Process failed: %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("split-read payload mismatch: got %q, want %q", got, payload)
		}
	})

	// 3. XRV account empty-flow mux check (XUDP allowed vs TCP-in-Mux / truncated rejected).
	t.Run("xrv_empty_flow_mux_xudp_guard", func(t *testing.T) {
		xrvUser, xrvValidator := newTestVLESSUser(t, vless.XRV)
		xh := &Handler{
			policyManager: policy.DefaultManager{},
			validator:     xrvValidator,
		}

		// Valid XUDP initial frame header: bytes[2]=0, bytes[3]=0, bytes[6]=2 (UDP).
		xudpMuxPrefix := []byte{0, 4, 0, 0, 1, 0, 2, 9, 9}
		xudpFrame := buildVLESSWireFrame(t, xrvUser, protocol.RequestCommandMux, "", xudpMuxPrefix)
		conn := &sliceConn{}
		conn.reset(xudpFrame)
		var muxRead []byte
		disp := &captureDispatcher{
			onDispatch: func(_ context.Context, _ xnet.Destination, link *transport.Link) error {
				var err error
				muxRead, err = drainLinkToBytes(link)
				return err
			},
		}
		ctx := session.ContextWithInbound(context.Background(), &session.Inbound{})
		if err := xh.Process(ctx, xnet.Network_TCP, conn, disp); err != nil {
			t.Fatalf("expected XUDP mux frame to pass, got: %v", err)
		}
		if !bytes.Equal(muxRead, xudpMuxPrefix) {
			t.Fatalf("muxRead = %v, want %v", muxRead, xudpMuxPrefix)
		}

		// Non-XUDP mux frame (TCP network=1) must be rejected and release reader.Buffer cleanly.
		tcpMuxFrame := buildVLESSWireFrame(t, xrvUser, protocol.RequestCommandMux, "", []byte{0, 4, 0, 0, 1, 0, 1})
		conn.reset(tcpMuxFrame)
		if err := xh.Process(session.ContextWithInbound(context.Background(), &session.Inbound{}), xnet.Network_TCP, conn, disp); err == nil {
			t.Fatal("expected non-XUDP mux with empty flow on XRV account to be rejected")
		}

		// Header-only mux frame (< 7 mux bytes in first read) must also be rejected without touching released buffer.
		shortMuxFrame := buildVLESSWireFrame(t, xrvUser, protocol.RequestCommandMux, "", nil)
		conn.reset(shortMuxFrame)
		if err := xh.Process(session.ContextWithInbound(context.Background(), &session.Inbound{}), xnet.Network_TCP, conn, disp); err == nil {
			t.Fatal("expected truncated mux with empty flow on XRV account to be rejected")
		}
	})

	// 4. HTTP path-routed fallback end-to-end forwarding.
	t.Run("http_path_fallback_forwarding", func(t *testing.T) {
		fbLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer fbLn.Close()

		const httpReq = "GET /healthz?probe=1 HTTP/1.1\r\nHost: example.com\r\n\r\n"
		const httpResp = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK"

		fbRecvCh := make(chan string, 1)
		go func() {
			sConn, err := fbLn.Accept()
			if err != nil {
				return
			}
			defer sConn.Close()
			_ = sConn.SetDeadline(time.Now().Add(3 * time.Second))
			reqBuf := make([]byte, len(httpReq))
			if _, err := io.ReadFull(sConn, reqBuf); err == nil {
				fbRecvCh <- string(reqBuf)
				_, _ = sConn.Write([]byte(httpResp))
			}
		}()

		fbHandler := &Handler{
			policyManager: policy.DefaultManager{},
			validator:     validator,
			fallbacks: map[string]map[string]map[string]*Fallback{
				"": {
					"": {
						"/healthz": {
							Type: "tcp",
							Dest: fbLn.Addr().String(),
						},
					},
				},
			},
		}

		clientSide, serverSide := net.Pipe()
		defer clientSide.Close()
		defer serverSide.Close()

		clientErrCh := make(chan error, 1)
		var respBytes []byte
		go func() {
			if _, err := clientSide.Write([]byte(httpReq)); err != nil {
				clientErrCh <- err
				return
			}
			var err error
			respBytes, err = io.ReadAll(clientSide)
			clientErrCh <- err
		}()

		ctx := session.ContextWithInbound(context.Background(), &session.Inbound{})
		_ = fbHandler.Process(ctx, xnet.Network_TCP, serverSide, nil)
		_ = serverSide.Close()

		if err := <-clientErrCh; err != nil {
			t.Fatalf("fallback client read/write failed: %v", err)
		}
		if gotReq := <-fbRecvCh; gotReq != httpReq {
			t.Fatalf("fallback backend received %q, want %q", gotReq, httpReq)
		}
		if string(respBytes) != httpResp {
			t.Fatalf("fallback client received %q, want %q", string(respBytes), httpResp)
		}
	})
}

func TestInboundProcessConcurrentRaceNoUseAfterRelease(t *testing.T) {
	user, validator := newTestVLESSUser(t, "")

	fbLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer fbLn.Close()

	go func() {
		for {
			c, err := fbLn.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(2 * time.Second))
				_, _ = io.Copy(io.Discard, c)
			}(c)
		}
	}()

	hNoFB := &Handler{
		policyManager: policy.DefaultManager{},
		validator:     validator,
	}
	hWithFB := &Handler{
		policyManager: policy.DefaultManager{},
		validator:     validator,
		fallbacks: map[string]map[string]map[string]*Fallback{
			"": {
				"": {
					"":     {Type: "tcp", Dest: fbLn.Addr().String()},
					"/api": {Type: "tcp", Dest: fbLn.Addr().String()},
				},
			},
		},
	}

	validPayload := bytes.Repeat([]byte("V"), 256)
	validFrame := buildVLESSWireFrame(t, user, protocol.RequestCommandTCP, "", validPayload)
	invalidFrame := []byte("GET /api?x=1 HTTP/1.1\r\nHost: decoy.example\r\n\r\n")

	disp := &captureDispatcher{
		onDispatch: func(_ context.Context, _ xnet.Destination, link *transport.Link) error {
			got, err := drainLinkToBytes(link)
			if err != nil {
				return err
			}
			if !bytes.Equal(got, validPayload) {
				t.Errorf("corrupted VLESS payload of len %d", len(got))
			}
			// Scrub a pooled buffer immediately to catch any concurrent stale slice alias under -race.
			b := buf.New()
			memset := b.Extend(buf.Size)
			for i := range memset {
				memset[i] = 0xA5
			}
			b.Release()
			return nil
		},
	}

	var wg sync.WaitGroup
	const workers = 16
	const iters = 30
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			conn := &sliceConn{}
			for i := 0; i < iters; i++ {
				ctx := session.ContextWithInbound(context.Background(), &session.Inbound{})
				switch (workerID + i) % 4 {
				case 0:
					conn.reset(validFrame)
					if err := hNoFB.Process(ctx, xnet.Network_TCP, conn, disp); err != nil {
						t.Errorf("valid no-fb Process failed: %v", err)
						return
					}
				case 1:
					conn.reset(validFrame)
					if err := hWithFB.Process(ctx, xnet.Network_TCP, conn, disp); err != nil {
						t.Errorf("valid with-fb Process failed: %v", err)
						return
					}
				case 2:
					conn.reset(invalidFrame)
					if err := hNoFB.Process(ctx, xnet.Network_TCP, conn, disp); err == nil {
						t.Error("expected rejection without fallback")
						return
					}
				case 3:
					c1, c2 := net.Pipe()
					go func() {
						_, _ = c2.Write(invalidFrame)
						_ = c2.Close()
					}()
					_ = hWithFB.Process(ctx, xnet.Network_TCP, c1, nil)
					_ = c1.Close()
				}
			}
		}(w)
	}
	wg.Wait()
}

type noopWarningLogger struct{}

func (noopWarningLogger) Handle(log.Message)     {}
func (noopWarningLogger) Severity() log.Severity { return log.Severity_Warning }

func TestInboundProcessEliminatesUnpooled8KiBAllocation(t *testing.T) {
	if raceEnabled {
		t.Skip("skipping exact heap-byte budget assertion under -race instrumentation")
	}
	log.RegisterHandler(noopWarningLogger{})

	user, validator := newTestVLESSUser(t, "")
	h := &Handler{
		policyManager: policy.DefaultManager{},
		validator:     validator,
	}
	frame := buildVLESSWireFrame(t, user, protocol.RequestCommandTCP, "", []byte("payload-bytes"))
	conn := &sliceConn{}
	disp := &captureDispatcher{
		onDispatch: func(_ context.Context, _ xnet.Destination, link *transport.Link) error {
			defer common.Close(link.Writer)
			for {
				mb, err := link.Reader.ReadMultiBuffer()
				buf.ReleaseMulti(mb)
				if err != nil {
					break
				}
			}
			return nil
		},
	}

	// Warm sync.Pool before measuring steady-state per-connection heap bytes
	// (do NOT call runtime.GC() after warmup, as GC drains sync.Pool).
	for i := 0; i < 64; i++ {
		conn.reset(frame)
		ctx := session.ContextWithInbound(context.Background(), &session.Inbound{})
		if err := h.Process(ctx, xnet.Network_TCP, conn, disp); err != nil {
			t.Fatalf("warmup Process: %v", err)
		}
	}

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	const runs = 500
	for i := 0; i < runs; i++ {
		conn.reset(frame)
		ctx := session.ContextWithInbound(context.Background(), &session.Inbound{})
		if err := h.Process(ctx, xnet.Network_TCP, conn, disp); err != nil {
			t.Fatalf("Process: %v", err)
		}
	}
	runtime.ReadMemStats(&after)

	bytesPerConn := float64(after.TotalAlloc-before.TotalAlloc) / runs
	t.Logf("steady-state VLESS Inbound Process heap allocation: %.1f B/conn", bytesPerConn)
	// Previously `buf.FromBytes(make([]byte, buf.Size))` leaked an unpooled 8,192 B
	// slice on every connection (~9.5+ KiB/conn). With pooled `buf.New()`, total
	// allocations stay far below a single 8,192 B buffer.
	if bytesPerConn >= buf.Size/2 {
		t.Fatalf("unpooled 8 KiB buffer escaped: %.1f B/conn (want < %d B/conn)", bytesPerConn, buf.Size/2)
	}
}

func BenchmarkInboundProcessPooledFirstBuffer(b *testing.B) {
	log.RegisterHandler(noopWarningLogger{})
	user, validator := newTestVLESSUser(b, "")
	h := &Handler{
		policyManager: policy.DefaultManager{},
		validator:     validator,
	}
	frame := buildVLESSWireFrame(b, user, protocol.RequestCommandTCP, "", []byte("benchmark-payload"))
	disp := &captureDispatcher{
		onDispatch: func(_ context.Context, _ xnet.Destination, link *transport.Link) error {
			defer common.Close(link.Writer)
			for {
				mb, err := link.Reader.ReadMultiBuffer()
				buf.ReleaseMulti(mb)
				if err != nil {
					break
				}
			}
			return nil
		},
	}

	conn := &sliceConn{}
	baseCtx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		conn.reset(frame)
		inb := &session.Inbound{}
		ctx := session.ContextWithInbound(baseCtx, inb)
		if err := h.Process(ctx, xnet.Network_TCP, conn, disp); err != nil {
			b.Fatal(err)
		}
	}
}
