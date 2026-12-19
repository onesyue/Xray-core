package dispatcher

import (
	"context"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
)

type testHandler struct {
	outbound.Handler
}

func (testHandler) Tag() string { return "known" }
func (testHandler) Dispatch(_ context.Context, link *transport.Link) {
	common.Interrupt(link.Reader)
	common.Close(link.Writer)
}

type testManager struct {
	outbound.Manager
	fallback outbound.Handler
}

func (m testManager) GetDefaultHandler() outbound.Handler { return m.fallback }
func (m testManager) GetHandler(tag string) outbound.Handler {
	if tag == "known" {
		return testHandler{}
	}
	return nil
}

type testRoute struct {
	routing.Route
	tag string
}

func (r testRoute) GetOutboundTag() string { return r.tag }
func (testRoute) GetRuleTag() string       { return "" }

type testRouter struct {
	routing.Router
	route routing.Route
}

func (r testRouter) PickRoute(routing.Context) (routing.Route, error) { return r.route, nil }

func testLink() *transport.Link {
	return &transport.Link{Reader: new(buf.MultiBufferContainer), Writer: new(buf.MultiBufferContainer)}
}

var testDest = net.TCPDestination(net.DomainAddress("target.test"), 443)

func TestDispatchRouteDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		name, forced string
		router       routing.Router
		fallback     outbound.Handler
		want         Diagnostics
	}{
		{"default", "", nil, testHandler{}, Diagnostics{Default: 1}},
		{"no default", "", nil, nil, Diagnostics{Unavailable: 1}},
		{"forced", "known", nil, nil, Diagnostics{Forced: 1}},
		{"missing forced", "missing", nil, testHandler{}, Diagnostics{Unavailable: 1}},
		{"rule", "", testRouter{route: testRoute{tag: "known"}}, nil, Diagnostics{Routed: 1}},
		{"missing rule", "", testRouter{route: testRoute{tag: "missing"}}, testHandler{}, Diagnostics{Unavailable: 1}},
		{"empty route", "", testRouter{}, testHandler{}, Diagnostics{Unavailable: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := &DefaultDispatcher{ohm: testManager{fallback: tc.fallback}, router: tc.router}
			ob := new(session.Outbound)
			ctx := session.ContextWithOutbounds(t.Context(), []*session.Outbound{ob})
			if tc.forced != "" {
				ctx = session.SetForcedOutboundTagToContext(ctx, tc.forced)
			}
			if err := d.DispatchLink(ctx, testDest, testLink()); err != nil {
				t.Fatal(err)
			}
			if d.Diagnostics() != tc.want || (ob.Tag == "") != (tc.want.Unavailable == 1) {
				t.Fatal("unexpected route selection or fallback")
			}
		})
	}
}

func TestConcurrentDispatchDiagnostics(t *testing.T) {
	d := &DefaultDispatcher{ohm: testManager{fallback: testHandler{}}}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 16 {
				if err := d.DispatchLink(t.Context(), testDest, testLink()); err != nil {
					t.Error(err)
					return
				}
				_ = d.Diagnostics()
			}
		}()
	}
	wg.Wait()
	if d.Diagnostics() != (Diagnostics{Default: 128}) {
		t.Fatal("concurrent route counts lost")
	}
}

func TestDispatchSniffRouteOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &DefaultDispatcher{ohm: testManager{fallback: testHandler{}}}
		ob := new(session.Outbound)
		ctx := session.ContextWithOutbounds(t.Context(), []*session.Outbound{ob})
		content := &session.Content{SniffingRequest: session.SniffingRequest{
			Enabled: true, RouteOnly: true, OverrideDestinationForProtocol: []string{"http"},
		}}
		ctx = session.ContextWithContent(ctx, content)
		link, err := d.Dispatch(ctx, testDest)
		if err != nil {
			t.Fatal(err)
		}
		defer common.Close(link.Writer)
		defer common.Interrupt(link.Reader)
		if err := link.Writer.WriteMultiBuffer(buf.MergeBytes(nil, []byte("GET / HTTP/1.1\r\nHost: sniff.test\r\n\r\n"))); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if ob.Target != testDest || ob.RouteTarget.Address != net.DomainAddress("sniff.test") || content.Protocol != "http1" {
			t.Fatal("route-only sniffing changed the wrong target")
		}
		if d.Diagnostics() != (Diagnostics{SniffMatched: 1, Default: 1}) {
			t.Fatal("asynchronous sniff decision missing")
		}
	})
}

type blockedReader struct {
	stop chan struct{}
}

func (r *blockedReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	<-r.stop
	return nil, io.EOF
}
func (r *blockedReader) Interrupt() { close(r.stop) }

func TestSniffCancellationInterruptsWrappedReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &DefaultDispatcher{ohm: testManager{fallback: testHandler{}}}
		ctx, cancel := context.WithCancel(session.ContextWithContent(t.Context(), &session.Content{
			SniffingRequest: session.SniffingRequest{Enabled: true},
		}))
		r := &blockedReader{stop: make(chan struct{})}
		link := testLink()
		link.Reader = r
		start := time.Now()
		go func() {
			if err := d.DispatchLink(ctx, testDest, link); err != nil {
				t.Error(err)
			}
		}()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case <-r.stop:
		default:
			close(r.stop)
			t.Fatal("pending reader survived cancellation")
		}
		if time.Since(start) != 0 || d.Diagnostics() != (Diagnostics{Canceled: 1, SniffMissed: 1}) {
			t.Fatal("canceled sniff waited for timeout or routed")
		}
	})
}

type finalRead struct{ buf.TimeoutReader }

func (finalRead) ReadMultiBufferTimeout(time.Duration) (buf.MultiBuffer, error) {
	return buf.MergeBytes(nil, []byte("last")), io.EOF
}

func TestCachedReaderRetainsFinalBytes(t *testing.T) {
	payload := buf.New()
	defer payload.Release()
	for _, timed := range []bool{false, true} {
		r := &cachedReader{reader: finalRead{}}
		if err := r.Cache(payload, time.Second); err != io.EOF {
			t.Fatal("missing terminal error")
		}
		read := r.ReadMultiBuffer
		if timed {
			read = func() (buf.MultiBuffer, error) { return r.ReadMultiBufferTimeout(time.Second) }
		}
		mb, err := read()
		if err != io.EOF || mb.Len() != 4 || string(mb[0].Bytes()) != "last" {
			t.Error("final bytes or terminal error lost")
		}
		buf.ReleaseMulti(mb)
		r.Interrupt()
		if _, err := read(); err != io.ErrClosedPipe {
			t.Fatal("read after interruption succeeded")
		}
	}
}

func TestRejectIncompleteDispatch(t *testing.T) {
	d := new(DefaultDispatcher)
	if _, err := d.Dispatch(t.Context(), net.Destination{Network: net.Network_TCP}); err == nil {
		t.Fatal("accepted missing address")
	}
	if err := d.DispatchLink(t.Context(), testDest, nil); err == nil {
		t.Fatal("accepted nil link")
	}
	ctx := session.ContextWithOutbounds(t.Context(), []*session.Outbound{nil})
	if err := d.DispatchLink(ctx, testDest, testLink()); err == nil {
		t.Fatal("accepted missing outbound")
	}
}

type gatedReader struct {
	gate  chan struct{}
	calls int
}

func (r *gatedReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	r.calls++
	<-r.gate
	return buf.MergeBytes(nil, []byte("next")), io.EOF
}

func TestTimeoutResumesSingleRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := &gatedReader{gate: make(chan struct{})}
		link := testLink()
		link.Reader = src
		r := WrapLink(t.Context(), nil, nil, link).Reader.(buf.TimeoutReader)
		for range 2 {
			if mb, err := r.ReadMultiBufferTimeout(time.Second); mb != nil || err != nil {
				t.Fatal("timeout should not terminate the stream")
			}
		}
		close(src.gate)
		mb, err := r.ReadMultiBuffer()
		defer buf.ReleaseMulti(mb)
		if err != io.EOF || mb.Len() != 4 || src.calls != 1 {
			t.Fatal("pending data lost or duplicated")
		}
	})
}

type recoverableReader struct {
	buf.MultiBufferContainer
	err    error
	closed bool
}

func (r *recoverableReader) ReturnAnError(err error) { r.err = err }
func (r *recoverableReader) Recover() error {
	err := r.err
	r.err = nil
	return err
}
func (r *recoverableReader) Interrupt() { r.closed = true }

func TestSniffAndAccountingPreserveMuxRecovery(t *testing.T) {
	src := new(recoverableReader)
	link := &transport.Link{Reader: src, Writer: buf.Discard}
	wrapped := WrapLink(t.Context(), nil, nil, link)
	r := &cachedReader{reader: &AccountingReader{Reader: wrapped.Reader.(buf.TimeoutReader)}}
	r.ReturnAnError(io.EOF)
	if err := r.Recover(); err != io.EOF || src.closed || src.err != nil {
		t.Fatal("temporary interruption was not recoverable")
	}
	r.Interrupt()
	if !src.closed {
		t.Fatal("final interruption did not reach the reader")
	}
}
