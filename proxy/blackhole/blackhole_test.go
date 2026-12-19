package blackhole_test

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/proxy/blackhole"
	"github.com/xtls/xray-core/transport"
)

func captureResponse(t *testing.T, response *blackhole.Response) []byte {
	t.Helper()
	ctx := session.ContextWithOutbounds(t.Context(), []*session.Outbound{{}})
	handler := common.Must2(blackhole.New(ctx, &blackhole.Config{Response: response}))
	clear(response.CustomResponseData)
	var output bytes.Buffer
	link := &transport.Link{Writer: buf.NewWriter(&output)}
	synctest.Test(t, func(t *testing.T) {
		if err := handler.Process(ctx, link, nil); err != nil {
			t.Fatal(err)
		}
	})
	return output.Bytes()
}

func TestBlackholeHTTPResponse(t *testing.T) {
	data := captureResponse(t, &blackhole.Response{Type: "http"})
	resp := common.Must2(http.ReadResponse(bufio.NewReader(bytes.NewReader(data)), nil))
	defer resp.Body.Close()
	if resp.StatusCode != 403 {
		t.Errorf("expected 403 response, got %d", resp.StatusCode)
	}
}

func TestBlackholeCustomResponse(t *testing.T) {
	expected := bytes.Repeat([]byte{42}, buf.Size+1000)
	actual := captureResponse(t, &blackhole.Response{
		Type: "custom", CustomResponseData: bytes.Clone(expected),
	})
	if !bytes.Equal(actual, expected) {
		t.Fatal("custom response changed after the input was reused")
	}
}

func TestBlackholeDiagnostics(t *testing.T) {
	if _, err := blackhole.New(t.Context(), nil); err == nil {
		t.Fatal("accepted nil configuration")
	}
	handler := common.Must2(blackhole.New(t.Context(), &blackhole.Config{}))
	process := func(ctx context.Context) error {
		return handler.Process(session.ContextWithOutbounds(ctx, []*session.Outbound{{}}), &transport.Link{}, nil)
	}
	ctx, counters := blackhole.WithDiagnostics(t.Context())
	child, separate := blackhole.WithDiagnostics(ctx)
	common.Must(process(t.Context()))
	common.Must(process(child))
	const calls = 32
	var wg sync.WaitGroup
	for range calls {
		wg.Go(func() {
			if process(ctx) != nil || handler.Process(ctx, &transport.Link{}, nil) == nil {
				t.Error("unexpected session result")
			}
			counters.Snapshot()
		})
	}
	wg.Wait()
	if s, e, c := counters.Snapshot(); s != 2*calls || e != calls || c != s {
		t.Fatalf("totals = %d %d %d", s, e, c)
	}
	if s, e, c := separate.Snapshot(); s != 1 || e != 0 || c != 1 {
		t.Fatalf("child totals = %d %d %d", s, e, c)
	}
}

func TestBlackholeInvalidLink(t *testing.T) {
	h := common.Must2(blackhole.New(t.Context(), &blackhole.Config{}))
	ctx := session.ContextWithOutbounds(t.Context(), []*session.Outbound{nil})
	if h.Process(ctx, &transport.Link{}, nil) == nil {
		t.Fatal("accepted nil outbound")
	}
	ctx = session.ContextWithOutbounds(t.Context(), []*session.Outbound{{Target: net.Destination{Network: net.Network_UDP}}})
	if h.Process(ctx, nil, nil) == nil || h.Process(ctx, &transport.Link{}, nil) == nil {
		t.Fatal("accepted missing UDP reader")
	}
	withResponse := common.Must2(blackhole.New(ctx, &blackhole.Config{Response: &blackhole.Response{Type: "http"}}))
	ctx = session.ContextWithOutbounds(t.Context(), []*session.Outbound{{}})
	if withResponse.Process(ctx, &transport.Link{}, nil) == nil {
		t.Fatal("accepted missing response writer")
	}
}

type cancelReader struct {
	cancel      context.CancelFunc
	interrupted bool
}

func (r *cancelReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	r.cancel()
	return nil, io.EOF
}
func (r *cancelReader) Interrupt() { r.interrupted = true }

func TestBlackholeUDPCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ctx, d := blackhole.WithDiagnostics(ctx)
		ctx = session.ContextWithOutbounds(ctx, []*session.Outbound{{Target: net.Destination{Network: net.Network_UDP}}})
		r := &cancelReader{cancel: cancel}
		h := common.Must2(blackhole.New(ctx, &blackhole.Config{}))
		start := time.Now()
		if h.Process(ctx, &transport.Link{Reader: r}, nil) != nil || !r.interrupted || !time.Now().Equal(start) {
			t.Fatal("cancellation did not interrupt the reader immediately")
		}
		if s, e, c := d.Snapshot(); s != 1 || e != 0 || c != 1 {
			t.Fatalf("totals = %d %d %d", s, e, c)
		}
	})
}

type failedWriter struct{}

func (failedWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	buf.ReleaseMulti(mb)
	return io.ErrClosedPipe
}

func TestBlackholeResponseFailureDiagnostics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, d := blackhole.WithDiagnostics(t.Context())
		ctx = session.ContextWithOutbounds(ctx, []*session.Outbound{{}})
		h := common.Must2(blackhole.New(ctx, &blackhole.Config{Response: &blackhole.Response{Type: "http"}}))
		if h.Process(ctx, &transport.Link{Writer: failedWriter{}}, nil) != nil {
			t.Fatal("response error changed the blocking result")
		}
		if s, e, c := d.Snapshot(); s != 1 || e != 1 || c != 1 {
			t.Fatalf("totals = %d %d %d", s, e, c)
		}
	})
}
