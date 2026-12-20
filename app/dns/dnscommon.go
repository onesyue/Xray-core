package dns

import (
	"context"
	"encoding/binary"
	"io"
	"math"
	"strings"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol/dns"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	dns_feature "github.com/xtls/xray-core/features/dns"

	"golang.org/x/net/dns/dnsmessage"
)

// Fqdn normalizes domain make sure it ends with '.'
// case-sensitive
func Fqdn(domain string) string {
	if len(domain) > 0 && strings.HasSuffix(domain, ".") {
		return domain
	}
	return domain + "."
}

type record struct {
	A    *IPRecord
	AAAA *IPRecord
}

// IPRecord is a cacheable item for a resolved domain
type IPRecord struct {
	ReqID     uint16
	IP        []net.IP
	Expire    time.Time
	RCode     dnsmessage.RCode
	RawHeader *dnsmessage.Header
}

func (r *IPRecord) getIPs() ([]net.IP, int64, error) {
	return r.getIPsAt(time.Now())
}

func (r *IPRecord) getIPsAt(now time.Time) ([]net.IP, int64, error) {
	if r == nil {
		return nil, 0, errRecordNotFound
	}

	var ttl int64
	if remaining := r.Expire.Sub(now); remaining > 0 {
		// Round up partial seconds without overflowing or reporting negative TTLs.
		ttl = 1 + int64((remaining-1)/time.Second)
	}

	if r.RCode != dnsmessage.RCodeSuccess {
		return nil, ttl, dns_feature.RCodeError(r.RCode)
	}
	if len(r.IP) == 0 {
		return nil, ttl, dns_feature.ErrEmptyResponse
	}

	return r.IP, ttl, nil
}

var errRecordNotFound = errors.New("record not found")

type dnsRequest struct {
	reqType dnsmessage.Type
	domain  string
	expire  time.Time
	msg     *dnsmessage.Message
}

func genEDNS0Options(clientIP net.IP, padding int) *dnsmessage.Resource {
	if len(clientIP) == 0 && padding == 0 {
		return nil
	}

	const EDNS0SUBNET = 0x8
	const EDNS0PADDING = 0xc

	opt := new(dnsmessage.Resource)
	common.Must(opt.Header.SetEDNS0(1350, 0xfe00, true))
	body := dnsmessage.OPTResource{}
	opt.Body = &body

	if len(clientIP) != 0 {
		var netmask int
		var family uint16

		if len(clientIP) == 4 {
			family = 1
			netmask = 24 // 24 for IPV4, 96 for IPv6
		} else {
			family = 2
			netmask = 96
		}

		b := make([]byte, 4)
		binary.BigEndian.PutUint16(b[0:], family)
		b[2] = byte(netmask)
		b[3] = 0
		switch family {
		case 1:
			ip := clientIP.To4().Mask(net.CIDRMask(netmask, net.IPv4len*8))
			needLength := (netmask + 8 - 1) / 8 // division rounding up
			b = append(b, ip[:needLength]...)
		case 2:
			ip := clientIP.Mask(net.CIDRMask(netmask, net.IPv6len*8))
			needLength := (netmask + 8 - 1) / 8 // division rounding up
			b = append(b, ip[:needLength]...)
		}

		body.Options = append(body.Options,
			dnsmessage.Option{
				Code: EDNS0SUBNET,
				Data: b,
			})
	}

	if padding != 0 {
		body.Options = append(body.Options,
			dnsmessage.Option{
				Code: EDNS0PADDING,
				Data: make([]byte, padding),
			})
	}

	return opt
}

func buildReqMsgs(domain string, option dns_feature.IPOption, reqIDGen func() uint16, reqOpts *dnsmessage.Resource) ([]*dnsRequest, error) {
	name, err := dnsmessage.NewName(domain)
	if err != nil {
		return nil, err
	}

	qA := dnsmessage.Question{
		Name:  name,
		Type:  dnsmessage.TypeA,
		Class: dnsmessage.ClassINET,
	}

	qAAAA := dnsmessage.Question{
		Name:  name,
		Type:  dnsmessage.TypeAAAA,
		Class: dnsmessage.ClassINET,
	}

	var reqs []*dnsRequest

	if option.IPv4Enable {
		msg := new(dnsmessage.Message)
		msg.Header.ID = reqIDGen()
		msg.Header.RecursionDesired = true
		msg.Questions = []dnsmessage.Question{qA}
		if reqOpts != nil {
			msg.Additionals = append(msg.Additionals, *reqOpts)
		}
		reqs = append(reqs, &dnsRequest{
			reqType: dnsmessage.TypeA,
			domain:  domain,
			msg:     msg,
		})
	}

	if option.IPv6Enable {
		msg := new(dnsmessage.Message)
		msg.Header.ID = reqIDGen()
		msg.Header.RecursionDesired = true
		msg.Questions = []dnsmessage.Question{qAAAA}
		if reqOpts != nil {
			msg.Additionals = append(msg.Additionals, *reqOpts)
		}
		reqs = append(reqs, &dnsRequest{
			reqType: dnsmessage.TypeAAAA,
			domain:  domain,
			msg:     msg,
		})
	}

	return reqs, nil
}

func packDNSFrame(req *dnsRequest) ([]byte, error) {
	b, err := dns.PackMessage(req.msg)
	if err != nil {
		return nil, err
	}
	defer b.Release()
	frame := make([]byte, 2, 2+int(b.Len()))
	binary.BigEndian.PutUint16(frame, uint16(b.Len()))
	return append(frame, b.Bytes()...), nil
}

// TCP and DoQ frame messages with a two-byte unsigned length. A short
// frame is invalid even when the bytes received form a complete answer.
func readDNSFrame(r io.Reader) ([]byte, error) {
	var header [2]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	payload := make([]byte, binary.BigEndian.Uint16(header[:]))
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, err
	}
	return payload, nil
}

var errTruncated = errors.New("DNS 响应已截断")

// Only a matching, complete reply can satisfy a request. UDP may retry a
// truncated message with EDNS, even when its answer section is incomplete.
func parseResponse(payload []byte, req *dnsRequest) (*IPRecord, error) {
	var parser dnsmessage.Parser
	h, err := parser.Start(payload)
	if err != nil {
		return nil, err
	}
	q, err := parser.Question()
	if err != nil {
		return nil, err
	}
	if !h.Response || h.ID != req.msg.ID || h.OpCode != req.msg.OpCode ||
		q.Type != req.reqType || q.Class != dnsmessage.ClassINET || !strings.EqualFold(q.Name.String(), req.domain) {
		return nil, errors.New("DNS 响应与请求不匹配")
	}
	if _, err := parser.Question(); err != dnsmessage.ErrSectionDone {
		return nil, errors.New("DNS 响应包含多余的问题")
	}
	if h.Truncated {
		return nil, errTruncated
	}

	rec := &IPRecord{ReqID: h.ID, RCode: h.RCode, RawHeader: &h}
	if h.RCode != dnsmessage.RCodeSuccess && h.RCode != dnsmessage.RCodeNameError {
		return rec, nil // Transient failures have no cache lifetime.
	}

	ttl := uint32(math.MaxInt32)
	for {
		ah, err := parser.AnswerHeader()
		if err == dnsmessage.ErrSectionDone {
			break
		}
		if err != nil {
			return nil, err
		}
		if ah.Type != q.Type || ah.Class != q.Class || h.RCode != dnsmessage.RCodeSuccess {
			// Aliases bound both positive and negative lifetimes. Ignored
			// families and classes must not shorten the queried record's TTL.
			if ah.Class == q.Class && ah.Type == dnsmessage.TypeCNAME {
				ttl = min(ttl, recordTTL(ah.TTL))
			}
			if err := parser.SkipAnswer(); err != nil {
				return nil, err
			}
			continue
		}
		switch ah.Type {
		case dnsmessage.TypeA:
			if ah.Length != net.IPv4len {
				return nil, errors.New("DNS 地址长度无效")
			}
			ans, err := parser.AResource()
			if err != nil {
				return nil, err
			}
			rec.IP = append(rec.IP, net.IPAddress(ans.A[:]).IP())
		case dnsmessage.TypeAAAA:
			if ah.Length != net.IPv6len {
				return nil, errors.New("DNS 地址长度无效")
			}
			ans, err := parser.AAAAResource()
			if err != nil {
				return nil, err
			}
			if ip := net.IPAddress(ans.AAAA[:]).IP(); len(ip) == net.IPv6len {
				rec.IP = append(rec.IP, ip)
			} else {
				continue
			}
		}
		ttl = min(ttl, recordTTL(ah.TTL))
	}

	if len(rec.IP) == 0 {
		negative, err := negativeTTL(&parser)
		if err != nil {
			return nil, err
		}
		ttl = min(ttl, negative)
	}
	if ttl != 0 {
		rec.Expire = time.Now().Add(time.Duration(ttl) * time.Second)
	}
	return rec, nil
}

// RFC 2181 section 8 treats a TTL with the high bit set as zero.
func recordTTL(ttl uint32) uint32 {
	if ttl > math.MaxInt32 {
		return 0
	}
	return ttl
}

// RFC 2308 sections 3 and 5 limit negative caching to the lesser of
// the authority SOA TTL and MINIMUM. No SOA means no negative cache.
func negativeTTL(parser *dnsmessage.Parser) (uint32, error) {
	for {
		h, err := parser.AuthorityHeader()
		if err == dnsmessage.ErrSectionDone {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		if h.Type == dnsmessage.TypeSOA && h.Class == dnsmessage.ClassINET {
			soa, err := parser.SOAResource()
			if err != nil {
				return 0, err
			}
			return min(recordTTL(h.TTL), recordTTL(soa.MinTTL)), nil
		}
		if err := parser.SkipAuthority(); err != nil {
			return 0, err
		}
	}
}

// toDnsContext create a new background context with parent inbound, session and dns log
func toDnsContext(ctx context.Context, addr string) context.Context {
	dnsCtx := core.ToBackgroundDetachedContext(ctx)
	if inbound := session.InboundFromContext(ctx); inbound != nil {
		dnsCtx = session.ContextWithInbound(dnsCtx, inbound)
	}
	dnsCtx = session.ContextWithContent(dnsCtx, session.ContentFromContext(ctx))
	dnsCtx = log.ContextWithAccessMessage(dnsCtx, &log.AccessMessage{
		From:   "DNS",
		To:     addr,
		Status: log.AccessAccepted,
		Reason: "",
	})
	return dnsCtx
}
