package dns

import (
	"context"
	go_errors "errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
	dns_proto "github.com/xtls/xray-core/common/protocol/dns"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/common/signal"
	"github.com/xtls/xray-core/common/task"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/dns"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
	"github.com/xtls/xray-core/transport/pipe"
	"golang.org/x/net/dns/dnsmessage"
)

// DiagnosticSnapshot counts incoming messages and their outcomes. Answered
// includes empty and negative IP replies. Forwarded counts successful upstream
// writes (direct rules and own links). Fallbacks counts non-IP hijack requests
// answered by the reject policy. Canceled lookups can have no final outcome.
type DiagnosticSnapshot struct {
	Queries, Malformed, Dropped, Rejected               uint64
	Answered, QueryErrors                               uint64
	Forwarded, ForwardErrors, Fallbacks, FallbackErrors uint64
}

type diagnosticKey struct{}
type diagnosticCounters struct {
	queries, malformed, dropped, rejected               atomic.Uint64
	answered, queryErrors                               atomic.Uint64
	forwarded, forwardErrors, fallbacks, fallbackErrors atomic.Uint64
}

// WithDiagnostics enables counters for ctx and its descendants. Only numeric
// totals are retained, independently of the handler and other contexts.
func WithDiagnostics(ctx context.Context) (context.Context, func() DiagnosticSnapshot) {
	d := new(diagnosticCounters)
	return context.WithValue(ctx, diagnosticKey{}, d), func() DiagnosticSnapshot {
		return DiagnosticSnapshot{
			Queries: d.queries.Load(), Malformed: d.malformed.Load(), Dropped: d.dropped.Load(), Rejected: d.rejected.Load(),
			Answered: d.answered.Load(), QueryErrors: d.queryErrors.Load(),
			Forwarded: d.forwarded.Load(), ForwardErrors: d.forwardErrors.Load(),
			Fallbacks: d.fallbacks.Load(), FallbackErrors: d.fallbackErrors.Load(),
		}
	}
}

func recordResult(err error, success, failure *atomic.Uint64) {
	if err != nil {
		failure.Add(1)
	} else {
		success.Add(1)
	}
}

func init() {
	common.Must(common.RegisterConfig((*Config)(nil), func(ctx context.Context, config interface{}) (interface{}, error) {
		cfg := config.(*Config)
		if cfg == nil {
			return nil, errors.New("missing DNS config")
		}
		h := new(Handler)
		if err := core.RequireFeatures(ctx, func(dnsClient dns.Client, policyManager policy.Manager) error {
			core.OptionalFeatures(ctx, func(fdns dns.FakeDNSEngine) {
				h.fdns = fdns
			})
			return h.Init(cfg, dnsClient, policyManager)
		}); err != nil {
			return nil, err
		}
		return h, nil
	}))
}

type DNSRule struct {
	action  RuleAction
	qTypes  []uint16
	domains geodata.DomainMatcher
	rCode   dnsmessage.RCode
}

func (r *DNSRule) matchQType(qType uint16) bool {
	if len(r.qTypes) == 0 {
		return true
	}
	for _, t := range r.qTypes {
		if t == qType {
			return true
		}
	}
	return false
}

func (r *DNSRule) Apply(qType uint16, domain string) bool {
	if !r.matchQType(qType) {
		return false
	}
	return r.domains == nil || r.domains.MatchAny(strings.TrimSuffix(strings.ToLower(domain), "."))
}

type ownLinkVerifier interface {
	IsOwnLink(ctx context.Context) bool
}

type Handler struct {
	client          dns.Client
	fdns            dns.FakeDNSEngine
	ownLinkVerifier ownLinkVerifier
	rewriteServer   net.Destination
	timeout         time.Duration
	rules           []*DNSRule
}

func (h *Handler) Init(config *Config, dnsClient dns.Client, policyManager policy.Manager) error {
	if err := config.Validate(); err != nil {
		return err
	}
	if dnsClient == nil || policyManager == nil {
		return errors.New("missing DNS client or policy manager")
	}
	h.client = dnsClient
	h.timeout = policyManager.ForLevel(config.UserLevel).Timeouts.ConnectionIdle

	if v, ok := dnsClient.(ownLinkVerifier); ok {
		h.ownLinkVerifier = v
	}

	if config.RewriteServer != nil {
		h.rewriteServer = config.RewriteServer.AsDestination()
	}

	h.rules = make([]*DNSRule, 0, len(config.Rule))
	for _, r := range config.Rule {
		rule := &DNSRule{
			action: r.Action,
			qTypes: make([]uint16, 0, len(r.QType)),
			rCode:  dnsmessage.RCode(r.RCode),
		}
		for _, t := range r.QType {
			rule.qTypes = append(rule.qTypes, uint16(t))
		}
		if len(r.Domain) > 0 {
			m, err := geodata.DomainReg.BuildDomainMatcher(r.Domain)
			if err != nil {
				return err
			}
			rule.domains = m
		}
		h.rules = append(h.rules, rule)
	}

	return nil
}

func (h *Handler) isOwnLink(ctx context.Context) bool {
	return h.ownLinkVerifier != nil && h.ownLinkVerifier.IsOwnLink(ctx)
}

func parseQuery(b []byte) (id uint16, qType dnsmessage.Type, domain string, ok bool) {
	var parser dnsmessage.Parser
	header, err := parser.Start(b)
	if err != nil {
		return
	}
	if header.Response {
		return
	}
	id = header.ID
	q, err := parser.Question()
	if err != nil {
		return
	}
	// Rules and local replies describe exactly one question. Check section
	// boundaries without unpacking resource data (including EDNS options).
	if parser.SkipQuestion() != dnsmessage.ErrSectionDone || parser.SkipAllAnswers() != nil ||
		parser.SkipAllAuthorities() != nil || parser.SkipAllAdditionals() != nil {
		return
	}
	qType = q.Type
	domain = q.Name.String()
	ok = true
	return
}

func (h *Handler) applyRules(qType dnsmessage.Type, domain string) (RuleAction, dnsmessage.RCode) {
	qCode := uint16(qType)
	for _, r := range h.rules {
		if r.Apply(qCode, domain) {
			return r.action, r.rCode
		}
	}
	if qType == dnsmessage.TypeA || qType == dnsmessage.TypeAAAA {
		return RuleAction_Hijack, dnsmessage.RCodeSuccess
	}
	return RuleAction_Return, dnsmessage.RCodeSuccess
}

// Local lookups, rule replies and upstream responses share a single link.
// LookupIP can finish after cancellation, even after Process has returned.
type responseWriter struct {
	mu     sync.Mutex
	ctx    context.Context
	writer dns_proto.MessageWriter
}

func (w *responseWriter) WriteMessage(b *buf.Buffer) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.ctx.Err(); err != nil {
		b.Release()
		return err
	}
	return w.writer.WriteMessage(b)
}

// After cancellation new responses are rejected under mu. Only an in-flight
// write can still be stuck behind a full downstream pipe.
func (w *responseWriter) unblock(out buf.Writer) {
	if w.mu.TryLock() {
		w.mu.Unlock()
		return
	}
	// A wrapper's Close may flush under the blocked write's lock. Reach the
	// underlying writer directly, bounding traversal in case of a cycle.
	for range 16 {
		switch v := out.(type) {
		case *buf.EndpointOverrideWriter:
			out = v.Writer
		case interface{ UnwrapWriter() buf.Writer }:
			out = v.UnwrapWriter()
		case *pipe.Writer:
			// Interrupt would discard already queued responses.
			_ = v.Close()
			return
		case common.Interruptible:
			v.Interrupt()
			return
		case net.Conn:
			_ = v.Close()
			return
		default:
			return
		}
	}
}

// Process implements proxy.Outbound.
func (h *Handler) Process(ctx context.Context, link *transport.Link, d internet.Dialer) error {
	if err := ctx.Err(); err != nil && !session.TimeoutOnlyFromContext(ctx) {
		return err
	}
	outbounds := session.OutboundsFromContext(ctx)
	if len(outbounds) == 0 {
		return errors.New("invalid outbound")
	}
	ob := outbounds[len(outbounds)-1]
	if ob == nil || (ob.Target.Network != net.Network_TCP && ob.Target.Network != net.Network_UDP) {
		return errors.New("invalid outbound")
	}

	srcNetwork := ob.Target.Network

	dest := ob.Target
	if h.rewriteServer.Network != net.Network_Unknown {
		dest.Network = h.rewriteServer.Network
	}
	if h.rewriteServer.Address != nil {
		dest.Address = h.rewriteServer.Address
	}
	if h.rewriteServer.Port != 0 {
		dest.Port = h.rewriteServer.Port
	}

	if (dest.Network != net.Network_TCP && dest.Network != net.Network_UDP) || dest.Address == nil || dest.Port == 0 {
		return errors.New("invalid DNS destination")
	}
	if dest.Address.Family().IsDomain() && (dest.Address.Domain() == "" || strings.ContainsAny(dest.Address.Domain(), " \t\r\n\x00")) {
		return errors.New("invalid DNS destination")
	}
	if link == nil || link.Reader == nil || link.Writer == nil {
		return errors.New("invalid DNS link")
	}
	ob.Name = "dns"
	diag, _ := ctx.Value(diagnosticKey{}).(*diagnosticCounters)
	if session.TimeoutOnlyFromContext(ctx) {
		ctx = context.WithoutCancel(ctx)
	}
	ctx, cancel := context.WithCancel(ctx)

	conn := &outboundConn{
		dialer: func() (stat.Connection, error) {
			if d == nil {
				return nil, errors.New("missing DNS dialer")
			}
			return d.Dial(ctx, dest)
		},
		connReady: make(chan struct{}),
	}

	var reader dns_proto.MessageReader
	var writer dns_proto.MessageWriter
	if srcNetwork == net.Network_TCP {
		reader = dns_proto.NewTCPReader(link.Reader)
		writer = &dns_proto.TCPWriter{
			Writer: link.Writer,
		}
	} else {
		reader = &dns_proto.UDPReader{
			Reader: link.Reader,
		}
		writer = &dns_proto.UDPWriter{
			Writer: link.Writer,
		}
	}

	var connReader dns_proto.MessageReader
	var connWriter dns_proto.MessageWriter
	if dest.Network == net.Network_TCP {
		connReader = dns_proto.NewTCPReader(buf.NewReader(conn))
		connWriter = &dns_proto.TCPWriter{
			Writer: buf.NewWriter(conn),
		}
	} else {
		connReader = &dns_proto.UDPReader{
			Reader: buf.NewPacketReader(conn),
		}
		connWriter = &dns_proto.UDPWriter{
			Writer: buf.NewWriter(conn),
		}
	}

	responses := &responseWriter{ctx: ctx, writer: writer}
	defer func() {
		cancel()
		responses.unblock(link.Writer)
	}()
	terminate := func() {
		cancel()
		_ = conn.Close()
	}
	timer := signal.CancelAfterInactivity(ctx, terminate, h.timeout)
	defer timer.SetTimeout(0)

	forward := func(b *buf.Buffer) error {
		err := connWriter.WriteMessage(b)
		if diag != nil {
			recordResult(err, &diag.forwarded, &diag.forwardErrors)
		}
		return err
	}

	request := func() error {
		defer timer.SetTimeout(0)
		for {
			b, err := reader.ReadMessage()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				b.Release()
				return err
			}

			timer.Update()
			if diag != nil {
				diag.queries.Add(1)
			}

			if h.isOwnLink(ctx) {
				if err := forward(b); err != nil {
					return err
				}
				continue
			}

			id, qType, domain, ok := parseQuery(b.Bytes())
			if !ok {
				if diag != nil {
					diag.malformed.Add(1)
				}
				b.Release()
				continue
			}

			action, rCode := h.applyRules(qType, domain)
			switch action {
			case RuleAction_Drop:
				b.Release()
				if diag != nil {
					diag.dropped.Add(1)
				}
			case RuleAction_Return:
				b.Release()
				err := h.rejectNonIPQuery(id, qType, domain, responses, rCode)
				if diag != nil {
					recordResult(err, &diag.rejected, &diag.queryErrors)
				}
				if err != nil {
					return err
				}
			case RuleAction_Hijack:
				b.Release()
				if qType != dnsmessage.TypeA && qType != dnsmessage.TypeAAAA {
					err := h.rejectNonIPQuery(id, qType, domain, responses, rCode)
					if diag != nil {
						recordResult(err, &diag.fallbacks, &diag.fallbackErrors)
					}
					if err != nil {
						return err
					}
				} else {
					go h.handleIPQuery(ctx, id, qType, domain, responses, timer, diag)
				}
			case RuleAction_Direct:
				if err := forward(b); err != nil {
					return err
				}
			default:
				b.Release()
				return errors.New("invalid DNS rule action")
			}
		}
	}

	response := func() error {
		defer timer.SetTimeout(0)
		for {
			b, err := connReader.ReadMessage()
			if err == io.EOF {
				return nil
			}

			if err != nil {
				return err
			}

			timer.Update()

			if err := responses.WriteMessage(b); err != nil {
				return err
			}
		}
	}

	if err := task.Run(ctx, request, response); err != nil {
		terminate()
		_ = common.Interrupt(link.Reader)
		return errors.New("connection ends").Base(err)
	}

	return nil
}

func (h *Handler) handleIPQuery(ctx context.Context, id uint16, qType dnsmessage.Type, domain string, writer dns_proto.MessageWriter, timer *signal.ActivityTimer, diag *diagnosticCounters) {
	if ctx.Err() != nil {
		return
	}
	var ips []net.IP
	var ttl uint32
	var err error

	switch qType {
	case dnsmessage.TypeA:
		ips, ttl, err = h.client.LookupIP(domain, dns.IPOption{
			IPv4Enable: true,
			IPv6Enable: false,
			FakeEnable: true,
		})
	case dnsmessage.TypeAAAA:
		ips, ttl, err = h.client.LookupIP(domain, dns.IPOption{
			IPv4Enable: false,
			IPv6Enable: true,
			FakeEnable: true,
		})
	}

	if ctx.Err() != nil {
		return
	}
	rCode := dns.RCodeFromError(err)
	// Even the smallest A answer needs a 10-byte header and 4 data bytes.
	if len(ips) > buf.Size/14 || (rCode == 0 && len(ips) == 0 && !go_errors.Is(err, dns.ErrEmptyResponse)) {
		if diag != nil {
			diag.queryErrors.Add(1)
		}
		return
	}

	b := buf.New()
	rawBytes := b.Extend(buf.Size)
	builder := dnsmessage.NewBuilder(rawBytes[:0], dnsmessage.Header{
		ID:                 id,
		RCode:              dnsmessage.RCode(rCode),
		RecursionAvailable: true,
		RecursionDesired:   true,
		Response:           true,
		Authoritative:      true,
	})
	builder.EnableCompression()
	common.Must(builder.StartQuestions())
	if err := builder.Question(dnsmessage.Question{
		Name:  dnsmessage.MustNewName(domain),
		Class: dnsmessage.ClassINET,
		Type:  qType,
	}); err != nil {
		if diag != nil {
			diag.queryErrors.Add(1)
		}
		b.Release()
		return
	}
	common.Must(builder.StartAnswers())

	rHeader := dnsmessage.ResourceHeader{Name: dnsmessage.MustNewName(domain), Class: dnsmessage.ClassINET, TTL: ttl}
	switch qType {
	case dnsmessage.TypeA:
		for _, ip := range ips {
			ip = ip.To4()
			if len(ip) == net.IPv4len {
				var r dnsmessage.AResource
				copy(r.A[:], ip)
				common.Must(builder.AResource(rHeader, r))
			}
		}
	case dnsmessage.TypeAAAA:
		for _, ip := range ips {
			ip = ip.To16()
			if len(ip) == net.IPv6len {
				var r dnsmessage.AAAAResource
				copy(r.AAAA[:], ip)
				common.Must(builder.AAAAResource(rHeader, r))
			}
		}
	}
	msgBytes, err := builder.Finish()
	if err != nil || len(msgBytes) > len(rawBytes) {
		if diag != nil {
			diag.queryErrors.Add(1)
		}
		b.Release()
		if timer != nil {
			timer.SetTimeout(0)
		}
		if len(msgBytes) > buf.Size {
			errors.LogError(context.Background(), "DNS response message too large")
		}
		return
	}
	b.Resize(0, int32(len(msgBytes)))

	err = writer.WriteMessage(b)
	if diag != nil {
		recordResult(err, &diag.answered, &diag.queryErrors)
	}
	if err != nil && timer != nil {
		timer.SetTimeout(0)
	}
}

func (h *Handler) rejectNonIPQuery(id uint16, qType dnsmessage.Type, domain string, writer dns_proto.MessageWriter, rCode dnsmessage.RCode) error {
	domainT := strings.TrimSuffix(domain, ".")
	if domainT == "" {
		return errors.New("empty domain name")
	}
	b := buf.New()
	rawBytes := b.Extend(buf.Size)
	builder := dnsmessage.NewBuilder(rawBytes[:0], dnsmessage.Header{
		ID:                 id,
		RCode:              rCode,
		RecursionAvailable: true,
		RecursionDesired:   true,
		Response:           true,
		Authoritative:      true,
	})
	builder.EnableCompression()
	common.Must(builder.StartQuestions())
	err := builder.Question(dnsmessage.Question{
		Name:  dnsmessage.MustNewName(domain),
		Class: dnsmessage.ClassINET,
		Type:  qType,
	})
	if err != nil {
		b.Release()
		return err
	}

	msgBytes, err := builder.Finish()
	if err != nil {
		b.Release()
		return err
	}
	b.Resize(0, int32(len(msgBytes)))

	return writer.WriteMessage(b)
}

type outboundConn struct {
	dialMu sync.Mutex
	access sync.Mutex
	dialer func() (stat.Connection, error)

	conn      net.Conn
	connReady chan struct{} // closed on first successful dial or close before dial
	closed    bool
}

func (c *outboundConn) dial() (net.Conn, error) {
	// Serialize dial attempts without blocking Close on the dialer.
	c.dialMu.Lock()
	defer c.dialMu.Unlock()
	c.access.Lock()
	conn, closed := c.conn, c.closed
	c.access.Unlock()
	if closed {
		return nil, errors.New("outbound connection closed")
	}
	if conn != nil {
		return conn, nil
	}

	conn, err := c.dialer()
	if err != nil {
		return nil, err
	}
	counter, wrapped := conn.(*stat.CounterConnection)
	if conn == nil || (wrapped && (counter == nil || counter.Connection == nil)) {
		return nil, errors.New("missing DNS outbound connection")
	}
	c.access.Lock()
	if c.closed {
		c.access.Unlock()
		_ = conn.Close()
		return nil, errors.New("outbound connection closed")
	}
	c.conn = conn
	close(c.connReady)
	c.access.Unlock()
	return conn, nil
}

func (c *outboundConn) Write(b []byte) (int, error) {
	conn, err := c.dial()
	if err != nil {
		return 0, err
	}
	return conn.Write(b)
}

func (c *outboundConn) Read(b []byte) (int, error) {
	<-c.connReady
	c.access.Lock()
	conn, closed := c.conn, c.closed
	c.access.Unlock()
	if closed {
		return 0, io.EOF
	}
	return conn.Read(b)
}

func (c *outboundConn) Close() error {
	c.access.Lock()
	if c.closed {
		c.access.Unlock()
		return nil
	}
	c.closed = true
	conn := c.conn
	if conn == nil {
		close(c.connReady)
	}
	c.access.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
	return nil
}
