package dns

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/dns"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
	"golang.org/x/net/dns/dnsmessage"
	"golang.org/x/net/http2"
)

type dohTransport func(*http.Request) (*http.Response, error)

func (rt dohTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	defer r.Body.Close()
	return rt(r)
}

func newTestDoH(t *testing.T, rt dohTransport) *DoHNameServer {
	t.Helper()
	s := NewDoHNameServer(&url.URL{Host: "resolver.test"}, nil, false, false, false, 0, nil)
	s.httpClient.Transport = rt
	t.Cleanup(func() { s.cacheController.cacheCleanup.Close() })
	return s
}

func TestDoHCancelAndWaiterTimeout(t *testing.T) {
	started := make(chan struct{})
	stopped := make(chan struct{})
	s := newTestDoH(t, func(req *http.Request) (*http.Response, error) {
		close(started)
		<-req.Context().Done()
		close(stopped)
		return nil, req.Context().Err()
	})
	option := dns.IPOption{IPv4Enable: true}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, _, err := s.QueryIP(ctx, "cancel.test", option)
		result <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("request did not start")
	}

	waiter, stop := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer stop()
	_, _, err := s.QueryIP(waiter, "cancel.test", option)
	if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		t.Fatalf("waiter did not honor its own deadline: %v, leader: %v", err, ctx.Err())
	}
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled query returned %v", err)
	}
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("HTTP request outlived cancellation")
	}
}

type dohBody struct {
	io.Reader
	closed bool
}

func (b *dohBody) Close() error {
	b.closed = true
	return nil
}

func TestDoHResponseCleanup(t *testing.T) {
	const limit = 65535
	for _, tc := range []struct {
		name                string
		code, size, maxRead int
		wantErr             bool
	}{
		{"success", http.StatusOK, limit, limit, false},
		{"oversized", http.StatusOK, limit * 2, limit + 1, true},
		{"status", http.StatusBadGateway, limit * 2, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := bytes.NewReader(make([]byte, tc.size))
			body := &dohBody{Reader: r}
			s := newTestDoH(t, func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: tc.code, Body: body}, nil
			})
			got, err := s.dohHTTPSContext(t.Context(), []byte{1})
			if (err != nil) != tc.wantErr || !body.closed || tc.size-r.Len() > tc.maxRead || (!tc.wantErr && len(got) != tc.size) {
				t.Fatalf("length %d, read %d, closed %v, err %v", len(got), tc.size-r.Len(), body.closed, err)
			}
		})
	}
}

type dohDispatcher struct {
	routing.Dispatcher
	cancel         context.CancelFunc
	ctx            context.Context
	reader, writer dohEndpoint
}

type dohEndpoint struct {
	closed int
}

func (ep *dohEndpoint) Close() error {
	ep.closed++
	return nil
}

func (*dohEndpoint) ReadMultiBuffer() (buf.MultiBuffer, error) {
	return nil, io.EOF
}

func (*dohEndpoint) WriteMultiBuffer(b buf.MultiBuffer) error {
	buf.ReleaseMulti(b)
	return nil
}

func (d *dohDispatcher) Dispatch(ctx context.Context, _ net.Destination) (*transport.Link, error) {
	d.ctx = ctx
	if d.cancel != nil {
		d.cancel()
	}
	return &transport.Link{Reader: &d.reader, Writer: &d.writer}, nil
}

func TestDoHDialCleanup(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		cancelDuringDispatch, h2c bool
	}{
		{"cancel", true, true},
		{"handshake failure", false, false},
		{"reusable connection", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.WithValue(t.Context(), core.XrayKey(1), &core.Instance{}))
			defer cancel()
			d := &dohDispatcher{}
			if tc.cancelDuringDispatch {
				d.cancel = cancel
			}
			s := NewDoHNameServer(&url.URL{Host: "resolver.test"}, d, tc.h2c, false, false, 0, nil)
			dial := s.httpClient.Transport.(*http2.Transport).DialTLSContext
			conn, err := dial(ctx, "tcp", "resolver.test:443", nil)
			if tc.cancelDuringDispatch || !tc.h2c {
				if err == nil || conn != nil || (tc.cancelDuringDispatch && !errors.Is(err, context.Canceled)) {
					t.Fatalf("dial returned %v, %v", conn, err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				cancel()
				if d.ctx.Err() != nil {
					t.Fatal("query cancellation closed a reusable link")
				}
				conn.Close()
			}
			if d.ctx.Err() == nil || d.reader.closed != 1 || d.writer.closed != 1 {
				t.Fatalf("dispatch context %v, reader closed %d, writer closed %d", d.ctx.Err(), d.reader.closed, d.writer.closed)
			}
		})
	}
}

func TestDoHPartialFailure(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer bool
	}{
		{"address", true},
		{"empty", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestDoH(t, func(r *http.Request) (*http.Response, error) {
				b, err := io.ReadAll(r.Body)
				if err != nil {
					return nil, err
				}
				var msg dnsmessage.Message
				if err := msg.Unpack(b); err != nil {
					return nil, err
				}
				if msg.Questions[0].Type == dnsmessage.TypeAAAA {
					return nil, io.ErrUnexpectedEOF
				}
				msg.Response = true
				if tc.answer {
					msg.Answers = []dnsmessage.Resource{{
						Header: dnsmessage.ResourceHeader{Name: msg.Questions[0].Name, Class: dnsmessage.ClassINET, TTL: 60},
						Body:   &dnsmessage.AResource{A: [4]byte{192, 0, 2, 1}},
					}}
				}
				b, err = msg.Pack()
				if err != nil {
					return nil, err
				}
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(b))}, nil
			})
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			ips, _, err := s.QueryIP(ctx, "partial.test", dns.IPOption{IPv4Enable: true, IPv6Enable: true})
			if got := SnapshotCache(s); got.Entries != 1 || got.Disabled {
				t.Fatalf("unexpected cache stats %+v", got)
			}
			if !tc.answer {
				if !errors.Is(err, errRecordNotFound) {
					t.Fatalf("empty answer masked a transport failure: %v", err)
				}
			} else if err != nil || len(ips) != 1 || ips[0].String() != "192.0.2.1" {
				t.Fatalf("expected the A answer despite the AAAA error: %v, %v", ips, err)
			}
		})
	}
}

func TestDoHCacheResultIsolation(t *testing.T) {
	s := newTestDoH(t, func(*http.Request) (*http.Response, error) {
		return nil, errors.New("unexpected cache miss")
	})
	s.cacheController.ips["cached.test."] = &record{A: &IPRecord{
		IP: []net.IP{{192, 0, 2, 1}}, Expire: time.Now().Add(time.Minute),
	}}
	for range 2 {
		ips, _, err := s.QueryIP(t.Context(), "cached.test", dns.IPOption{IPv4Enable: true})
		if err != nil || len(ips) != 1 || ips[0].String() != "192.0.2.1" {
			t.Fatalf("unexpected cached response: %v, %v", ips, err)
		}
		ips[0][3]++
		ips[0] = nil
	}
}
