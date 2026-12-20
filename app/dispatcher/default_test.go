package dispatcher

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/pipe"
)

type lateReader struct {
	buf.TimeoutReader
	started, resume chan struct{}
	data            buf.MultiBuffer
}

func (r *lateReader) ReadMultiBufferTimeout(time.Duration) (buf.MultiBuffer, error) {
	close(r.started)
	<-r.resume
	return r.data, io.EOF
}

func (r *lateReader) Interrupt() { close(r.resume) }

func TestCachedReaderInterruptDuringRead(t *testing.T) {
	source := &lateReader{
		started: make(chan struct{}), resume: make(chan struct{}),
		data: buf.MergeBytes(nil, []byte("late")),
	}
	r := &cachedReader{reader: &AccountingReader{Reader: source}}
	b := buf.New()
	defer b.Release()
	done := make(chan error, 1)
	go func() { done <- r.Cache(b, time.Second) }()
	<-source.started
	r.Interrupt()
	r.Interrupt()
	select {
	case err := <-done:
		if err != io.ErrClosedPipe || source.data[0] != nil || !b.IsEmpty() {
			t.Fatalf("late data was retained, err = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("interrupt did not unblock the read")
	}
	if mb, err := r.ReadMultiBufferTimeout(time.Second); mb != nil || err != io.ErrClosedPipe {
		t.Fatalf("read after interrupt = %d bytes, %v", mb.Len(), err)
	}
}

type dispatchManager struct {
	outbound.Manager
	handler outbound.Handler
}

func (m dispatchManager) GetDefaultHandler() outbound.Handler { return m.handler }
func (m dispatchManager) GetHandler(tag string) outbound.Handler {
	if tag == "selected" {
		return m.handler
	}
	return nil
}

type dispatchHandler struct {
	outbound.Handler
	run func(context.Context, *transport.Link)
}

func (h dispatchHandler) Tag() string                                        { return "selected" }
func (h dispatchHandler) Dispatch(ctx context.Context, link *transport.Link) { h.run(ctx, link) }

type dispatchRoute struct {
	routing.Context
	tag string
}

func (r dispatchRoute) GetOutboundGroupTags() []string { return nil }
func (r dispatchRoute) GetOutboundTag() string         { return r.tag }
func (r dispatchRoute) GetRuleTag() string             { return "" }

type dispatchRouter struct {
	routing.DefaultRouter
	pick func() (routing.Route, error)
}

func (r dispatchRouter) PickRoute(routing.Context) (routing.Route, error) { return r.pick() }

func TestDispatchRouting(t *testing.T) {
	for _, tc := range []struct {
		name, forced, rule string
		noDefault          bool
		want               Diagnostics
	}{
		{"default", "", "", false, Diagnostics{RouteDefault: 1}},
		{"forced beats rule", "selected", "missing", false, Diagnostics{RouteForced: 1}},
		{"rule", "", "selected", false, Diagnostics{RouteRule: 1}},
		{"missing forced", "missing", "selected", false, Diagnostics{RouteMissing: 1}},
		{"missing rule", "", "missing", false, Diagnostics{RouteMissing: 1}},
		{"missing default", "", "", true, Diagnostics{RouteMissing: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			enableDiagnostics(t)
			calls := 0
			m := dispatchManager{}
			if !tc.noDefault {
				m.handler = dispatchHandler{run: func(context.Context, *transport.Link) { calls++ }}
			}
			d := DefaultDispatcher{ohm: m, router: dispatchRouter{pick: func() (routing.Route, error) {
				if tc.rule == "" {
					return nil, common.ErrNoClue
				}
				return dispatchRoute{tag: tc.rule}, nil
			}}}
			ctx := session.SetForcedOutboundTagToContext(t.Context(), tc.forced)
			up, send := pipe.New()
			recv, down := pipe.New()
			defer up.Interrupt()
			defer recv.Interrupt()
			link := &transport.Link{Reader: up, Writer: down}
			if err := d.DispatchLink(ctx, net.TCPDestination(net.LocalHostIP, 80), link); err != nil {
				t.Fatal(err)
			}
			if link.Reader != up || link.Writer != down {
				t.Fatal("dispatcher replaced caller endpoints")
			}
			if tc.want.RouteMissing != 0 {
				if calls != 0 {
					t.Fatal("missing route reached a handler")
				}
				if err := send.WriteMultiBuffer(buf.MergeBytes(nil, []byte{1})); err != io.ErrClosedPipe {
					t.Fatalf("uplink error = %v", err)
				}
				if _, err := recv.ReadMultiBufferTimeout(time.Second); err != io.EOF {
					t.Fatalf("downlink error = %v", err)
				}
			} else if calls != 1 {
				t.Fatalf("handler calls = %d", calls)
			}
			if got := SnapshotDiagnostics(); got != tc.want {
				t.Fatalf("diagnostics = %+v, want %+v", got, tc.want)
			}
		})
	}
}

type finalReader string

func (r finalReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	return buf.MergeBytes(nil, []byte(r)), io.EOF
}

func TestDispatchSniffReplayAndFallback(t *testing.T) {
	enableDiagnostics(t)
	dest := net.TCPDestination(net.LocalHostIP, 80)
	for _, tc := range []struct{ name, data, protocol string }{
		{"match", "GET / HTTP/1.1\r\nHost: example.test\r\n\r\n", "http1"},
		{"truncated", "G", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := &session.Content{SniffingRequest: session.SniffingRequest{
				Enabled: true, OverrideDestinationForProtocol: []string{"http"},
			}}
			ctx := session.ContextWithContent(t.Context(), content)
			link := &transport.Link{Reader: finalReader(tc.data), Writer: buf.Discard}
			d := DefaultDispatcher{ohm: dispatchManager{handler: dispatchHandler{run: func(ctx context.Context, l *transport.Link) {
				mb, err := l.Reader.ReadMultiBuffer()
				defer buf.ReleaseMulti(mb)
				if err != io.EOF || mb.String() != tc.data {
					t.Fatalf("replayed %d bytes with error %v", mb.Len(), err)
				}
				target := session.OutboundsFromContext(ctx)[0].Target
				if content.Protocol != tc.protocol || (tc.protocol == "" && target != dest) ||
					(tc.protocol != "" && target.Address != net.DomainAddress("example.test")) {
					t.Fatal("incorrect protocol or target")
				}
			}}}}
			if err := d.DispatchLink(ctx, dest, link); err != nil {
				t.Fatal(err)
			}
		})
	}
	got := SnapshotDiagnostics()
	if got.SniffMatches != 1 || got.SniffFallbacks != 1 || got.RouteDefault != 2 {
		t.Fatalf("diagnostics = %+v", got)
	}
}

func TestDispatchRejectsIncompleteLinks(t *testing.T) {
	enableDiagnostics(t)
	d := DefaultDispatcher{ohm: dispatchManager{}}
	for _, link := range []*transport.Link{
		nil, {Reader: finalReader("")}, {Writer: buf.Discard},
		{Reader: (*pipe.Reader)(nil), Writer: buf.Discard},
		{Reader: finalReader(""), Writer: (*pipe.Writer)(nil)},
	} {
		if WrapLink(t.Context(), nil, nil, link) != nil {
			t.Fatal("wrapped an incomplete link")
		}
		if err := d.DispatchLink(t.Context(), net.TCPDestination(net.LocalHostIP, 80), link); err != io.ErrClosedPipe {
			t.Fatalf("invalid link error = %v", err)
		}
	}
	if got := SnapshotDiagnostics().DispatchRejected; got != 5 {
		t.Fatalf("rejections = %d", got)
	}
}

func TestDispatchCloseDuringRouting(t *testing.T) {
	enableDiagnostics(t)
	started, resume := make(chan struct{}), make(chan struct{})
	d := DefaultDispatcher{
		ohm: dispatchManager{handler: dispatchHandler{run: func(_ context.Context, link *transport.Link) {
			t.Error("unexpected handoff after shutdown")
			common.Close(link.Writer)
		}}},
		router: dispatchRouter{pick: func() (routing.Route, error) {
			close(started)
			<-resume
			return nil, common.ErrNoClue
		}},
	}
	dest := net.TCPDestination(net.LocalHostIP, 80)
	link, err := d.Dispatch(t.Context(), dest)
	if err != nil {
		t.Fatal(err)
	}
	<-started
	common.Must(d.Close())
	if l, err := d.Dispatch(t.Context(), dest); l != nil || err != io.ErrClosedPipe {
		t.Fatalf("dispatch after close returned %p, %v", l, err)
	}
	if err := d.DispatchLink(t.Context(), dest, link); err != io.ErrClosedPipe {
		t.Fatalf("dispatch link after close error = %v", err)
	}
	// Restart while the old request is still inside PickRoute.
	common.Must(d.Start())
	close(resume)
	if _, err := link.Reader.(buf.TimeoutReader).ReadMultiBufferTimeout(2 * time.Second); err != io.EOF {
		t.Fatalf("downlink error = %v", err)
	}
	if got := SnapshotDiagnostics(); got != (Diagnostics{DispatchRejected: 3}) {
		t.Fatalf("diagnostics = %+v", got)
	}
}
