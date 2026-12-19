package dns

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/buf"
	udp "github.com/xtls/xray-core/common/protocol/udp"
	"github.com/xtls/xray-core/common/task"
	"github.com/xtls/xray-core/features/dns"
	"golang.org/x/net/dns/dnsmessage"
)

type testRoundTrip func(*http.Request) (*http.Response, error)

func (f testRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type countingBody struct {
	io.Reader
	read   int
	closed bool
}

func (b *countingBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	b.read += n
	return n, err
}

func (b *countingBody) Close() error {
	b.closed = true
	return nil
}

func TestDoHResponseLimit(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		status, size, wantRead int
		ok                     bool
	}{
		{"maximum", http.StatusOK, 65535, 65535, true},
		{"one extra", http.StatusOK, 65536, 65536, false},
		{"oversized", http.StatusOK, 100000, 65536, false},
		{"non success", http.StatusBadGateway, 100000, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := &countingBody{Reader: bytes.NewReader(make([]byte, tc.size))}
			s := DoHNameServer{dohURL: "https://dns.test/query", httpClient: &http.Client{Transport: testRoundTrip(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: tc.status, Body: body, ContentLength: -1}, nil
			})}}
			payload, err := s.dohHTTPSContext(t.Context(), nil)
			if (err == nil) != tc.ok || body.read != tc.wantRead || !body.closed || (tc.ok && len(payload) != tc.size) || (!tc.ok && payload != nil) {
				t.Fatal("response size, error or close mismatch")
			}
		})
	}
}

func TestDNSFrameLength(t *testing.T) {
	req := testRequest(t)
	query, err := packDNSFrame(req)
	if err != nil || int(binary.BigEndian.Uint16(query)) != len(query)-2 {
		t.Fatal("invalid query frame")
	}
	reply := packReply(t, testReply(req))
	for _, tc := range []struct {
		name  string
		frame []byte
		ok    bool
	}{
		{"short prefix", []byte{0}, false},
		{"short body", append(binary.BigEndian.AppendUint16(nil, uint16(len(reply)+1)), reply...), false},
		{"complete", append(binary.BigEndian.AppendUint16(nil, uint16(len(reply))), reply...), true},
		{"maximum", append([]byte{255, 255}, make([]byte, 65535)...), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, err := readDNSFrame(bytes.NewReader(tc.frame))
			if (err == nil) != tc.ok || (!tc.ok && b != nil) || (tc.ok && !bytes.Equal(b, tc.frame[2:])) {
				t.Fatal("wrong frame result")
			}
		})
	}
}

func TestTCPReadCancellation(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	s := TCPNameServer{cacheController: testCache(t, false, 0), dial: func(context.Context) (net.Conn, error) { return client, nil }}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	responses := make(chan dnsResponse, 1)
	if err := s.sendQuery(ctx, responses, testDomain, dns.IPOption{IPv4Enable: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := readDNSFrame(server); err != nil {
		t.Fatal(err)
	}
	cancel()
	if r := <-responses; r.err == nil || r.rec != nil {
		t.Fatal("unexpected answer on canceled read")
	}
}

func TestQUICCanceledDial(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	s := new(QUICNameServer)
	if _, err := s.getConnection(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled query attempted to dial")
	}
}

func TestUDPPendingRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := testCache(t, false, 0)
		s := &ClassicNameServer{cacheController: c, requests: make(map[uint16]*udpDnsRequest)}
		s.requestsCleanup = &task.Periodic{Interval: time.Minute, Execute: s.RequestsCleanup}
		defer s.requestsCleanup.Close()
		out := make(chan dnsResponse, 2)
		add := func(ctx context.Context) *udpDnsRequest {
			req := &udpDnsRequest{dnsRequest: *testRequest(t), ctx: ctx, responses: out}
			if !s.addPendingRequest(req) {
				t.Fatal("request rejected")
			}
			return req
		}
		receive := func(m dnsmessage.Message) {
			s.HandleResponse(t.Context(), &udp.Packet{Payload: buf.FromBytes(packReply(t, m))})
		}
		req := add(t.Context())
		if s.addPendingRequest(&udpDnsRequest{dnsRequest: *testRequest(t)}) {
			t.Fatal("replaced a pending request")
		}
		m := testReply(&req.dnsRequest)
		m.Questions[0].Type = dnsmessage.TypeAAAA
		receive(m)
		if len(out) != 0 || len(s.requests) != 1 || c.findRecords(testDomain) != nil {
			t.Fatal("wrong question consumed request")
		}
		receive(testReply(&req.dnsRequest))
		if r := <-out; r.err != nil || r.rec == nil || len(s.requests) != 0 {
			t.Fatal("matching reply lost")
		}
		previous := c.findRecords(testDomain)
		late := add(t.Context())
		late.expire = time.Now()
		receive(testReply(&late.dnsRequest))
		if r := <-out; !errors.Is(r.err, context.DeadlineExceeded) || c.findRecords(testDomain) != previous {
			t.Fatal("late answer accepted")
		}
		retry := add(t.Context())
		retry.msg.Additionals = []dnsmessage.Resource{{}}
		m = testReply(&retry.dnsRequest)
		m.Truncated = true
		receive(m)
		if r := <-out; !errors.Is(r.err, errTruncated) || c.findRecords(testDomain) != previous {
			t.Fatal("truncated retry cached")
		}
		ctx, cancel := context.WithCancel(t.Context())
		add(ctx)
		cancel()
		synctest.Wait()
		if len(s.requests) != 0 {
			t.Fatal("canceled request retained")
		}
		overdue := add(t.Context())
		overdue.expire = time.Now()
		if err := s.RequestsCleanup(); err != nil || !errors.Is((<-out).err, context.DeadlineExceeded) {
			t.Fatal("cleanup lost timeout")
		}
	})
}
