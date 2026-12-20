package dns

import (
	"context"
	stdtls "crypto/tls"
	"encoding/binary"
	"io"
	"net/url"
	"sync"
	"time"

	"github.com/apernet/quic-go"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	dns_feature "github.com/xtls/xray-core/features/dns"
	"github.com/xtls/xray-core/transport/internet/tls"
	"golang.org/x/net/http2"
	"golang.org/x/sync/singleflight"
)

// NextProtoDQ - During connection establishment, DNS/QUIC support is indicated
// by selecting the ALPN token "dq" in the crypto handshake.
const NextProtoDQ = "doq"

const handshakeTimeout = time.Second * 8

// QUICNameServer implemented DNS over QUIC
type QUICNameServer struct {
	sync.RWMutex
	cacheController *CacheController
	destination     *net.Destination
	connection      *quic.Conn
	dialing         chan struct{}
	queries         singleflight.Group
	tlsConfig       *stdtls.Config
	clientIP        net.IP
}

// NewQUICNameServer creates DNS-over-QUIC client object for local resolving
func NewQUICNameServer(url *url.URL, disableCache bool, serveStale bool, serveExpiredTTL uint32, clientIP net.IP) (*QUICNameServer, error) {
	var err error
	port := net.Port(853)
	if url.Port() != "" {
		port, err = net.PortFromString(url.Port())
		if err != nil {
			return nil, err
		}
	}
	dest := net.UDPDestination(net.ParseAddress(url.Hostname()), port)

	tlsConfig := tls.Config{ServerName: dest.Address.String()}
	s := &QUICNameServer{
		tlsConfig:       tlsConfig.GetTLSConfig(tls.WithNextProto("http/1.1", http2.NextProtoTLS, NextProtoDQ)),
		cacheController: NewCacheController(url.String(), disableCache, serveStale, serveExpiredTTL),
		destination:     &dest,
		clientIP:        clientIP,
	}

	errors.LogInfo(context.Background(), "DNS: created Local DNS-over-QUIC client for ", url.String())
	return s, nil
}

// Name implements Server.
func (s *QUICNameServer) Name() string {
	return s.cacheController.name
}

// IsDisableCache implements Server.
func (s *QUICNameServer) IsDisableCache() bool {
	return s.cacheController.disableCache
}

func (s *QUICNameServer) newReqID() uint16 {
	return 0
}

// getCacheController implements CachedNameServer.
func (s *QUICNameServer) getCacheController() *CacheController { return s.cacheController }

// sendQuery implements CachedNameServer.
func (s *QUICNameServer) sendQuery(ctx context.Context, noResponseErrCh chan<- error, fqdn string, option dns_feature.IPOption) {
	(&quicLookup{QUICNameServer: s}).sendQuery(ctx, noResponseErrCh, fqdn, option)
}

// A transport failure produces no cache record. Retain its cause for the
// caller instead of reporting a cache miss.
type quicLookup struct {
	*QUICNameServer
	fail context.CancelCauseFunc
}

func (s *quicLookup) sendQuery(ctx context.Context, noResponseErrCh chan<- error, fqdn string, option dns_feature.IPOption) {
	if ctx.Err() != nil {
		return
	}
	errors.LogInfo(ctx, s.Name(), " querying: ", fqdn)

	report := func(err error) {
		if s.fail != nil {
			s.fail(err)
		}
		if noResponseErrCh != nil {
			select {
			case noResponseErrCh <- err:
			case <-ctx.Done():
			}
		}
	}
	reqs, err := buildReqMsgs(fqdn, option, s.newReqID, genEDNS0Options(s.clientIP, 0))
	if err != nil {
		if option.IPv4Enable {
			report(err)
		}
		if option.IPv6Enable {
			report(err)
		}
		return
	}

	for _, req := range reqs {
		go func() {
			rec, err := s.exchange(ctx, req)
			if err != nil {
				if ctx.Err() == nil {
					errors.LogInfoInner(ctx, err, "failed QUIC DNS query for ", fqdn)
					report(err)
				}
				return
			}
			if ctx.Err() == nil {
				s.cacheController.updateRecord(req, rec)
			}
		}()
	}
}

func (s *QUICNameServer) exchange(ctx context.Context, req *dnsRequest) (*IPRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	packet, err := req.msg.AppendPack(make([]byte, 2, 512))
	if err != nil {
		return nil, errors.New("failed to pack DNS query").Base(err)
	}
	binary.BigEndian.PutUint16(packet, uint16(len(packet)-2))

	stream, err := s.openStream(ctx)
	if err != nil {
		return nil, errors.New("failed to open QUIC stream").Base(err)
	}
	defer stream.CancelRead(0)
	// The context passed to OpenStreamSync only covers opening the stream.
	stop := context.AfterFunc(ctx, func() { _ = stream.SetDeadline(time.Now()) })
	defer stop()
	if _, err := stream.Write(packet); err != nil {
		stream.CancelWrite(0)
		return nil, errors.New("failed to send DNS query").Base(err)
	}
	if err := stream.Close(); err != nil {
		return nil, errors.New("failed to finish DNS query").Base(err)
	}
	return readQUICResponse(stream)
}

func readQUICResponse(r io.Reader) (*IPRecord, error) {
	var size [2]byte
	if _, err := io.ReadFull(r, size[:]); err != nil {
		return nil, errors.New("failed to read DNS response length").Base(err)
	}
	resp := buf.New()
	defer resp.Release()
	if _, err := resp.ReadFullFrom(r, int32(binary.BigEndian.Uint16(size[:]))); err != nil {
		return nil, errors.New("failed to read DNS response").Base(err)
	}
	return parseResponse(resp.Bytes())
}

// QueryIP implements Server.
func (s *QUICNameServer) QueryIP(ctx context.Context, domain string, option dns_feature.IPOption) ([]net.IP, uint32, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if !option.IPv4Enable && !option.IPv6Enable {
		return nil, 0, dns_feature.ErrEmptyResponse
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
	}
	ctx = session.ContextWithContent(ctx, &session.Content{Protocol: "quic", SkipDNSResolve: true})
	if !option.IPv4Enable || !option.IPv6Enable {
		r := s.queryFamily(ctx, domain, option)
		return r.ips, r.ttl, r.error
	}

	// Cache errors have no family tag. Keep A and AAAA independent so a
	// broken stream cannot consume the other family's answer or cancel it.
	v4, v6 := option, option
	v4.IPv6Enable, v6.IPv4Enable = false, false
	done := make(chan result, 1)
	go func() { done <- s.queryFamily(ctx, domain, v4) }()
	aaaa := s.queryFamily(ctx, domain, v6)
	a := <-done
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	switch {
	case a.error != nil && aaaa.error != nil:
		return nil, 0, mergeQueryErrors(domain, []error{a.error, aaaa.error})
	case a.error != nil:
		return aaaa.ips, aaaa.ttl, nil
	case aaaa.error != nil:
		return a.ips, a.ttl, nil
	default:
		ips := append(a.ips[:len(a.ips):len(a.ips)], aaaa.ips...)
		return ips, min(a.ttl, aaaa.ttl, dns_feature.DefaultTTL), nil
	}
}

func (s *QUICNameServer) queryFamily(ctx context.Context, domain string, option dns_feature.IPOption) result {
	// The cache coalesces misses with a blocking Do. Let each QUIC caller
	// stop waiting independently, including callers sharing the same lookup.
	key := Fqdn(domain)
	if option.IPv4Enable {
		key += "4"
	}
	if option.IPv6Enable {
		key += "6"
	}
	for {
		done := s.queries.DoChan(key, func() (any, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			lookupCtx, cancel := context.WithCancelCause(ctx)
			defer cancel(nil)
			lookup := &quicLookup{QUICNameServer: s, fail: cancel}
			ips, ttl, err := queryIP(lookupCtx, lookup, domain, option)
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if cause := context.Cause(lookupCtx); cause != nil && err != nil {
				return result{error: cause}, nil
			}
			return result{ips, ttl, err}, nil
		})
		select {
		case <-ctx.Done():
			return result{error: ctx.Err()}
		case out := <-done:
			if err := ctx.Err(); err != nil {
				return result{error: err}
			}
			if out.Err != nil {
				// The leader was canceled. A live waiter still needs an answer.
				continue
			}
			return out.Val.(result)
		}
	}
}

func (s *QUICNameServer) getConnection(ctx context.Context) (*quic.Conn, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.Lock()
		if conn := s.connection; conn != nil && conn.Context().Err() == nil {
			s.Unlock()
			return conn, nil
		}
		if wait := s.dialing; wait != nil {
			s.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-wait:
				continue
			}
		}
		s.dialing = make(chan struct{})
		s.Unlock()

		// Only one caller dials. Waiters can leave without waiting for the handshake.
		conn, err := s.openConnection(ctx)
		if err != nil && ctx.Err() == nil {
			conn, err = s.openConnection(ctx)
		}
		s.Lock()
		s.connection = conn
		close(s.dialing)
		s.dialing = nil
		s.Unlock()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return conn, err
	}
}

func (s *QUICNameServer) openConnection(ctx context.Context) (*quic.Conn, error) {
	dest := *s.destination
	if dest.Address.Family().IsDomain() {
		// DialAddr resolves hostnames without the caller's context.
		ips, err := net.DefaultResolver.LookupIP(ctx, "ip", dest.Address.Domain())
		if err != nil {
			return nil, err
		}
		if len(ips) == 0 {
			return nil, dns_feature.ErrEmptyResponse
		}
		dest.Address = net.IPAddress(ips[0])
		// Match ResolveUDPAddr's preference for IPv4 when resolving a hostname.
		for _, ip := range ips {
			if ip.To4() != nil {
				dest.Address = net.IPAddress(ip)
				break
			}
		}
	}
	conn, err := quic.DialAddr(ctx, dest.NetAddr(), s.tlsConfig, &quic.Config{HandshakeIdleTimeout: handshakeTimeout})
	if err != nil {
		return nil, err
	}
	log.Record(&log.AccessMessage{
		From:   "DNS",
		To:     s.destination,
		Status: log.AccessAccepted,
		Detour: "local",
	})
	return conn, nil
}

func (s *QUICNameServer) openStream(ctx context.Context) (*quic.Stream, error) {
	conn, err := s.getConnection(ctx)
	if err != nil {
		return nil, err
	}
	return conn.OpenStreamSync(ctx)
}
