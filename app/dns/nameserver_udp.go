package dns

import (
	"context"
	"encoding/binary"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol/dns"
	udp_proto "github.com/xtls/xray-core/common/protocol/udp"
	"github.com/xtls/xray-core/common/task"
	dns_feature "github.com/xtls/xray-core/features/dns"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport/internet/udp"
	"golang.org/x/net/dns/dnsmessage"
)

// ClassicNameServer implemented traditional UDP DNS.
type ClassicNameServer struct {
	sync.RWMutex
	cacheController *CacheController
	address         *net.Destination
	requests        map[uint16]*udpDnsRequest
	udpServer       *udp.Dispatcher
	requestsCleanup *task.Periodic
	reqID           uint32
	clientIP        net.IP
}

type udpDnsRequest struct {
	dnsRequest
	ctx       context.Context
	responses chan<- dnsResponse
	stop      func() bool
}

// NewClassicNameServer creates udp server object for remote resolving.
func NewClassicNameServer(address net.Destination, dispatcher routing.Dispatcher, disableCache bool, serveStale bool, serveExpiredTTL uint32, clientIP net.IP) *ClassicNameServer {
	// default to 53 if unspecific
	if address.Port == 0 {
		address.Port = net.Port(53)
	}

	s := &ClassicNameServer{
		cacheController: NewCacheController(strings.ToUpper(address.String()), disableCache, serveStale, serveExpiredTTL),
		address:         &address,
		requests:        make(map[uint16]*udpDnsRequest),
		clientIP:        clientIP,
	}
	s.requestsCleanup = &task.Periodic{
		Interval: time.Minute,
		Execute:  s.RequestsCleanup,
	}
	s.udpServer = udp.NewDispatcher(dispatcher, s.HandleResponse)

	errors.LogInfo(context.Background(), "DNS: created UDP client initialized for ", address.NetAddr())
	return s
}

// Name implements Server.
func (s *ClassicNameServer) Name() string {
	return s.cacheController.name
}

// IsDisableCache implements Server.
func (s *ClassicNameServer) IsDisableCache() bool {
	return s.cacheController.disableCache
}

// RequestsCleanup clears expired items from cache
func (s *ClassicNameServer) RequestsCleanup() error {
	now := time.Now()
	s.Lock()
	defer s.Unlock()

	if len(s.requests) == 0 {
		return errors.New(s.Name(), " nothing to do. stopping...")
	}

	for id, req := range s.requests {
		if !now.Before(req.expire) {
			delete(s.requests, id)
			req.stop()
			req.responses <- dnsResponse{req.reqType, nil, context.DeadlineExceeded}
		}
	}

	if len(s.requests) == 0 {
		s.requests = make(map[uint16]*udpDnsRequest)
	}

	return nil
}

// HandleResponse handles udp response packet from remote DNS server.
func (s *ClassicNameServer) HandleResponse(ctx context.Context, packet *udp_proto.Packet) {
	defer packet.Payload.Release()
	payload := packet.Payload.Bytes()
	if len(payload) < 2 {
		return
	}
	id := binary.BigEndian.Uint16(payload)
	s.RLock()
	req := s.requests[id]
	s.RUnlock()
	if req == nil {
		return
	}

	rec, err := parseResponse(payload, &req.dnsRequest)
	if err != nil && err != errTruncated {
		// A mismatched or malformed datagram must not consume the request.
		return
	}
	if !s.removePending(req) {
		return
	}
	req.stop()
	if req.ctx.Err() != nil {
		return
	}
	if !time.Now().Before(req.expire) {
		err = context.DeadlineExceeded
	}
	if err == errTruncated && len(req.msg.Additionals) == 0 {
		opt := dnsmessage.Resource{Body: &dnsmessage.OPTResource{}}
		common.Must(opt.Header.SetEDNS0(1350, 0xfe00, true))
		retry := *req
		msg := *req.msg
		msg.Additionals = []dnsmessage.Resource{opt}
		msg.ID = s.newReqID()
		retry.msg = &msg
		s.dispatch(&retry)
		return
	}
	if err == nil {
		s.cacheController.updateRecord(&req.dnsRequest, rec)
	}
	req.responses <- dnsResponse{req.reqType, rec, err}
}

// The ID may have been reused while the reply was being parsed.
func (s *ClassicNameServer) removePending(req *udpDnsRequest) bool {
	s.Lock()
	defer s.Unlock()
	if s.requests[req.msg.ID] != req {
		return false
	}
	delete(s.requests, req.msg.ID)
	return true
}

func (s *ClassicNameServer) newReqID() uint16 {
	return uint16(atomic.AddUint32(&s.reqID, 1))
}

func (s *ClassicNameServer) addPendingRequest(req *udpDnsRequest) bool {
	s.Lock()
	id := req.msg.ID
	if s.requests[id] != nil {
		s.Unlock()
		return false
	}
	req.expire = time.Now().Add(time.Second * 8)
	s.requests[id] = req
	req.stop = context.AfterFunc(req.ctx, func() { s.removePending(req) })
	s.Unlock()
	// Cancellation may have emptied the map before the first sweep.
	_ = s.requestsCleanup.Start()
	return true
}

func (s *ClassicNameServer) dispatch(req *udpDnsRequest) {
	if req.ctx.Err() != nil {
		return
	}
	b, err := dns.PackMessage(req.msg)
	if err != nil {
		req.responses <- dnsResponse{req.reqType, nil, err}
		return
	}
	if !s.addPendingRequest(req) {
		b.Release()
		req.responses <- dnsResponse{req.reqType, nil, errors.New("DNS 请求编号冲突")}
		return
	}
	s.udpServer.Dispatch(toDnsContext(req.ctx, s.address.String()), *s.address, b)
}

// getCacheController implements CachedNameserver.
func (s *ClassicNameServer) getCacheController() *CacheController {
	return s.cacheController
}

// sendQuery implements CachedNameserver.
func (s *ClassicNameServer) sendQuery(ctx context.Context, responses chan<- dnsResponse, fqdn string, option dns_feature.IPOption) error {
	errors.LogInfo(ctx, s.Name(), " querying DNS for: ", fqdn)

	reqs, err := buildReqMsgs(fqdn, option, s.newReqID, genEDNS0Options(s.clientIP, 0))
	if err != nil {
		errors.LogErrorInner(ctx, err, "failed to build dns query for ", fqdn)
		return err
	}

	for _, req := range reqs {
		s.dispatch(&udpDnsRequest{dnsRequest: *req, ctx: ctx, responses: responses})
	}
	return nil
}

// QueryIP implements Server.
func (s *ClassicNameServer) QueryIP(ctx context.Context, domain string, option dns_feature.IPOption) ([]net.IP, uint32, error) {
	return queryIP(ctx, s, domain, option)
}
