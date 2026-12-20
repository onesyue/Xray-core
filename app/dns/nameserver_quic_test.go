package dns

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"io"
	"net/url"
	"slices"
	"testing"
	"time"

	"github.com/apernet/quic-go"
	"github.com/google/go-cmp/cmp"
	"github.com/miekg/dns"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol/tls/cert"
	featureDNS "github.com/xtls/xray-core/features/dns"
)

// Exercise the real handshake and DoQ framing with a test-only trust root.
func newQUICFixture(t *testing.T) (*QUICNameServer, *quic.Listener) {
	t.Helper()
	c, _ := cert.MustGenerate(nil, func(c *x509.Certificate) {
		c.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
	})
	pair, err := tls.X509KeyPair(c.ToPEM())
	if err != nil {
		t.Fatal(err)
	}
	listener, err := quic.ListenAddr("127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{pair}, NextProtos: []string{NextProtoDQ},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	s, err := NewQUICNameServer(&url.URL{Scheme: "quic", Host: listener.Addr().String()}, false, false, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	s.tlsConfig.RootCAs = x509.NewCertPool()
	s.tlsConfig.RootCAs.AddCert(pair.Leaf)
	t.Cleanup(func() {
		s.RLock()
		conn := s.connection
		s.RUnlock()
		if conn != nil {
			_ = conn.CloseWithError(0, "")
		}
		_ = s.cacheController.cacheCleanup.Close()
	})
	return s, listener
}

func startQUICQuery(ctx context.Context, s *QUICNameServer, opt featureDNS.IPOption) <-chan result {
	done := make(chan result, 1)
	go func() {
		ips, ttl, err := s.QueryIP(ctx, "google.com", opt)
		done <- result{ips, ttl, err}
	}()
	return done
}

func readQUICQuery(t *testing.T, ctx context.Context, conn *quic.Conn) (*quic.Stream, *dns.Msg) {
	t.Helper()
	stream, err := conn.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	deadline, _ := ctx.Deadline()
	if err := stream.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	packet, err := io.ReadAll(stream)
	if err != nil || len(packet) < 2 || int(binary.BigEndian.Uint16(packet)) != len(packet)-2 {
		t.Fatalf("invalid query framing: %x, %v", packet, err)
	}
	req := new(dns.Msg)
	if err := req.Unpack(packet[2:]); err != nil || req.Id != 0 || len(req.Question) != 1 || req.Question[0].Name != "google.com." {
		t.Fatalf("unexpected query: %v, %v", req, err)
	}
	return stream, req
}

func writeQUICAnswer(t *testing.T, stream *quic.Stream, req *dns.Msg) {
	t.Helper()
	resp := new(dns.Msg).SetReply(req)
	answer := "google.com. 60 IN A 192.0.2.1"
	if req.Question[0].Qtype == dns.TypeAAAA {
		answer = "google.com. 60 IN AAAA 2001:db8::1"
	}
	rr, err := dns.NewRR(answer)
	if err != nil {
		t.Fatal(err)
	}
	resp.Answer = []dns.RR{rr}
	packet, err := resp.Pack()
	if err != nil {
		t.Fatal(err)
	}
	frame := binary.BigEndian.AppendUint16(nil, uint16(len(packet)))
	if _, err := stream.Write(append(frame, packet...)); err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestQUICPartialFailure(t *testing.T) {
	s, listener := newQUICFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	done := startQUICQuery(ctx, s, featureDNS.IPOption{IPv4Enable: true, IPv6Enable: true})
	conn, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	first, req := readQUICQuery(t, ctx, conn)
	second, other := readQUICQuery(t, ctx, conn)
	if req.Question[0].Qtype == dns.TypeAAAA {
		first, second = second, first
		req = other
	}
	if _, err := second.Write([]byte{0, 12, 0}); err != nil {
		t.Fatal(err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	writeQUICAnswer(t, first, req)
	got := <-done
	if got.error != nil || len(got.ips) != 1 || !got.ips[0].Equal(net.ParseIP("192.0.2.1")) || got.ttl == 0 {
		t.Fatalf("partial response = %v", got)
	}
}

func checkQUICAnswer(t *testing.T, opt featureDNS.IPOption, want []net.IP) {
	t.Helper()
	s, listener := newQUICFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	done := startQUICQuery(ctx, s, opt)
	conn, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for range want {
		stream, req := readQUICQuery(t, ctx, conn)
		writeQUICAnswer(t, stream, req)
	}
	got := <-done
	if got.error != nil || got.ttl == 0 || !slices.EqualFunc(got.ips, want, func(a, b net.IP) bool { return len(a) == len(b) && a.Equal(b) }) {
		t.Fatalf("query = %v, %d, %v, want %v", got.ips, got.ttl, got.error, want)
	}
	// No new streams are answered, so the second lookup must hit the cache.
	ips, _, err := s.QueryIP(ctx, "google.com", opt)
	if err != nil || cmp.Diff(ips, got.ips) != "" {
		t.Fatalf("cache = %v, %v, want %v", ips, err, got.ips)
	}
}

func TestQUICNameServer(t *testing.T) {
	checkQUICAnswer(t, featureDNS.IPOption{IPv4Enable: true, IPv6Enable: true}, []net.IP{net.ParseIP("192.0.2.1").To4(), net.ParseIP("2001:db8::1")})
}

func TestQUICNameServerWithIPv4Override(t *testing.T) {
	checkQUICAnswer(t, featureDNS.IPOption{IPv4Enable: true}, []net.IP{net.ParseIP("192.0.2.1").To4()})
}

func TestQUICNameServerWithIPv6Override(t *testing.T) {
	checkQUICAnswer(t, featureDNS.IPOption{IPv6Enable: true}, []net.IP{net.ParseIP("2001:db8::1")})
}

func TestQUICCancelStream(t *testing.T) {
	s, listener := newQUICFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var conn *quic.Conn
	for i := range 8 {
		queryCtx, stop := context.WithCancel(ctx)
		done := startQUICQuery(queryCtx, s, featureDNS.IPOption{IPv4Enable: true})
		if i == 0 {
			var err error
			conn, err = listener.Accept(ctx)
			if err != nil {
				stop()
				t.Fatal(err)
			}
		}
		stream, _ := readQUICQuery(t, ctx, conn)
		stop()
		if r := <-done; !errors.Is(r.error, context.Canceled) {
			t.Fatalf("canceled query = %v", r)
		}
		select {
		case <-stream.Context().Done():
		case <-ctx.Done():
			t.Fatal("peer never received cancellation")
		}
	}
}

func TestQUICResponseShortRead(t *testing.T) {
	for _, packet := range [][]byte{{0}, append([]byte{0, 13}, make([]byte, 12)...)} {
		if _, err := readQUICResponse(bytes.NewReader(packet)); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("truncated response returned %v", err)
		}
	}
}

func TestQUICCancelHandshake(t *testing.T) {
	udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = udp.Close() }()
	s, err := NewQUICNameServer(&url.URL{Scheme: "quic", Host: udp.LocalAddr().String()}, false, false, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := s.getConnection(ctx)
		done <- err
	}()
	if err := udp.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := udp.Read(make([]byte, 1500)); err != nil {
		t.Fatal(err)
	}

	waitCtx, stop := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer stop()
	if _, err := s.getConnection(waitCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting for dial = %v", err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("dial = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("dial continued after cancellation")
	}
}

func TestQUICSharedQueryDeadlineAndTransportError(t *testing.T) {
	s, listener := newQUICFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	opt := featureDNS.IPOption{IPv4Enable: true}
	done := startQUICQuery(ctx, s, opt)
	conn, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	stream, _ := readQUICQuery(t, ctx, conn)
	waitCtx, stop := context.WithTimeout(ctx, 20*time.Millisecond)
	defer stop()
	if _, _, err := s.QueryIP(waitCtx, "google.com", opt); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting query = %v", err)
	}
	if _, err := stream.Write([]byte{0, 12, 0}); err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	if got := <-done; !errors.Is(got.error, io.ErrUnexpectedEOF) || got.ips != nil || got.ttl != 0 {
		t.Fatalf("truncated response = %v", got)
	}
}
