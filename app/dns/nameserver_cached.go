package dns

import (
	"context"
	go_errors "errors"
	"time"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/dns"
	"golang.org/x/net/dns/dnsmessage"
	"golang.org/x/sync/singleflight"
)

type CachedNameserver interface {
	getCacheController() *CacheController

	sendQuery(ctx context.Context, responses chan<- dnsResponse, fqdn string, option dns.IPOption) error
}

// One completion per family, including transport errors. Never let a failed
// AAAA request consume the slot for an outstanding A request, or vice versa.
type dnsResponse struct {
	qtype dnsmessage.Type
	rec   *IPRecord
	err   error
}

// Each stream has one request and owns its deadline and cancellation.
func (c *CacheController) sendRequests(ctx context.Context, reqs []*dnsRequest, responses chan<- dnsResponse,
	protocol string, exchange func(context.Context, *dnsRequest) ([]byte, error),
) {
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(5 * time.Second)
	}
	for _, req := range reqs {
		go func() {
			dnsCtx := session.ContextWithContent(ctx, &session.Content{Protocol: protocol, SkipDNSResolve: true})
			dnsCtx, cancel := context.WithDeadline(dnsCtx, deadline)
			defer cancel()
			payload, err := exchange(dnsCtx, req)
			var rec *IPRecord
			if err == nil {
				rec, err = parseResponse(payload, req)
			}
			responses <- dnsResponse{req.reqType, rec, err}
		}()
	}
}

// Results may be shared by both the cache and concurrent singleflight callers.
func cloneIPs(ips []net.IP) []net.IP {
	if ips == nil {
		return nil
	}
	out := make([]net.IP, len(ips))
	for i, ip := range ips {
		out[i] = append(net.IP(nil), ip...)
	}
	return out
}

// lookupIP returns a borrowed result. Use the same instant for eligibility
// and both TTLs so a lookup cannot cross from a hit to a stale serve mid-read.
func (c *CacheController) lookupIP(fqdn string, option dns.IPOption) ([]net.IP, int64, error) {
	rec := c.findRecords(fqdn)
	d := c.diagnostics.Load()
	if rec != nil {
		now := time.Now()
		if (!option.IPv4Enable || c.usable(rec.A, now)) && (!option.IPv6Enable || c.usable(rec.AAAA, now)) {
			ips, ttl, err := mergeAt(option, rec.A, rec.AAAA, now)
			if ttl > 0 {
				c.stats.hits.Add(1)
				if d != nil {
					d.hits.Add(1)
				}
			} else {
				c.stats.staleServes.Add(1)
				if d != nil {
					d.staleServes.Add(1)
				}
			}
			return ips, ttl, err
		}
	}
	c.stats.misses.Add(1)
	if d != nil {
		d.misses.Add(1)
	}
	return nil, 0, errRecordNotFound
}

func queryIP(ctx context.Context, s CachedNameserver, domain string, option dns.IPOption) ([]net.IP, uint32, error) {
	fqdn := Fqdn(domain)

	cache := s.getCacheController()
	if !option.IPv4Enable && !option.IPv6Enable {
		return nil, 0, dns.ErrEmptyResponse
	}
	if !cache.disableCache {
		if ips, ttl, err := cache.lookupIP(fqdn, option); err != errRecordNotFound {
			if ttl > 0 {
				errors.LogDebugInner(ctx, err, cache.name, " cache HIT ", fqdn)
				log.Record(&log.DNSLog{Server: cache.name, Domain: fqdn, Result: ips, Status: log.DNSCacheHit, Error: err})
				return cloneIPs(ips), uint32(ttl), err
			}
			errors.LogDebugInner(ctx, err, cache.name, " cache OPTIMISTE ", fqdn)
			log.Record(&log.DNSLog{Server: cache.name, Domain: fqdn, Result: ips, Status: log.DNSCacheOptimiste, Error: err})
			startQueries(ctx, s, fqdn, option, true)
			return cloneIPs(ips), 1, err
		}
	}

	return fetch(ctx, s, fqdn, option)
}

type familyResult struct {
	rec    *IPRecord
	err    error
	cached bool
}

// Share each wire question independently. A dual-stack lookup can join
// either or both single-family lookups without sharing their merged result.
func startQueries(ctx context.Context, s CachedNameserver, fqdn string, option dns.IPOption, refresh bool) (a, aaaa <-chan singleflight.Result) {
	if option.IPv4Enable {
		a = startQuery(ctx, s, fqdn, dnsmessage.TypeA, refresh)
	}
	if option.IPv6Enable {
		aaaa = startQuery(ctx, s, fqdn, dnsmessage.TypeAAAA, refresh)
	}
	return
}

func startQuery(ctx context.Context, s CachedNameserver, fqdn string, qtype dnsmessage.Type, refresh bool) <-chan singleflight.Result {
	cache := s.getCacheController()
	key := fqdn + "4"
	if qtype == dnsmessage.TypeAAAA {
		key = fqdn + "6"
	}
	return cache.requestGroup.DoChan(key, func() (any, error) {
		// A previous flight may have published this family after the miss
		// or while the other family is still pending. Never reuse stale here.
		if !cache.disableCache {
			if entry := cache.findRecords(fqdn); entry != nil {
				rec := entry.A
				if qtype == dnsmessage.TypeAAAA {
					rec = entry.AAAA
				}
				if rec != nil && time.Now().Before(rec.Expire) {
					return familyResult{rec: rec, cached: true}, nil
				}
			}
		}
		// Only the leader needs a detached refresh deadline. DoChan buffers
		// the result, so stale callers need no goroutine to wait for it.
		if refresh {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(context.WithoutCancel(ctx), 8*time.Second)
			defer cancel()
		}
		response := queryFamily(ctx, s, fqdn, qtype)
		if response.err != nil {
			if ctx.Err() != context.Canceled && !go_errors.Is(response.err, context.Canceled) {
				cache.stats.upstreamErrors.Add(1)
			}
			// Only the leader's own cancellation permits a waiter to retry.
			return familyResult{err: response.err}, ctx.Err()
		}
		if code := response.rec.RCode; code != dnsmessage.RCodeSuccess && code != dnsmessage.RCodeNameError {
			cache.stats.upstreamErrors.Add(1)
		}
		cache.updateRecord(&dnsRequest{domain: fqdn, reqType: qtype}, response.rec)
		return familyResult{rec: response.rec}, nil
	})
}

func queryFamily(ctx context.Context, s CachedNameserver, fqdn string, qtype dnsmessage.Type) dnsResponse {
	if err := ctx.Err(); err != nil {
		return dnsResponse{qtype, nil, err}
	}
	// A transport may complete after cancellation. Only the current flight
	// can publish its reply, and a late worker must still be able to exit.
	responses := make(chan dnsResponse, 1)
	option := dns.IPOption{IPv4Enable: qtype == dnsmessage.TypeA, IPv6Enable: qtype == dnsmessage.TypeAAAA}
	if err := s.sendQuery(ctx, responses, fqdn, option); err != nil {
		return dnsResponse{qtype, nil, err}
	}
	select {
	case <-ctx.Done():
		return dnsResponse{qtype, nil, ctx.Err()}
	case response := <-responses:
		if err := ctx.Err(); err != nil {
			return dnsResponse{qtype, nil, err}
		}
		if response.err == nil && (response.rec == nil || response.qtype != qtype) {
			return dnsResponse{qtype, nil, dns.ErrEmptyResponse}
		}
		return response
	}
}

func fetch(ctx context.Context, s CachedNameserver, fqdn string, option dns.IPOption) ([]net.IP, uint32, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	start := time.Now()
	type family struct {
		qtype   dnsmessage.Type
		done    <-chan singleflight.Result
		retried bool
		result  familyResult
	}
	a, aaaa := family{qtype: dnsmessage.TypeA}, family{qtype: dnsmessage.TypeAAAA}
	a.done, aaaa.done = startQueries(ctx, s, fqdn, option, false)
	for a.done != nil || aaaa.done != nil {
		var v singleflight.Result
		var current *family
		select {
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		case v = <-a.done:
			current = &a
		case v = <-aaaa.done:
			current = &aaaa
		}
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		if v.Err != nil && v.Shared && !current.retried {
			// The leader left. Retry only the interrupted family once,
			// preserving any successful sibling.
			current.retried = true
			current.done = startQuery(ctx, s, fqdn, current.qtype, false)
			continue
		}
		current.done = nil
		current.result = v.Val.(familyResult)
	}
	cache := s.getCacheController()
	ips, ttl, err := cache.mergeFetched(a.result, aaaa.result, time.Now())
	log.Record(&log.DNSLog{Server: cache.name, Domain: fqdn, Result: ips, Status: log.DNSQueried, Elapsed: time.Since(start), Error: err})
	return cloneIPs(ips), ttl, err
}

func (c *CacheController) mergeFetched(a, aaaa familyResult, now time.Time) ([]net.IP, uint32, error) {
	var failure error
	for _, answer := range []*familyResult{&a, &aaaa} {
		if answer.err != nil {
			failure = answer.err
		}
		// The first answer may expire while waiting for its sibling.
		// A wire TTL of zero is different: deliver it once, without caching.
		if rec := answer.rec; rec != nil && !rec.Expire.IsZero() && !c.usable(rec, now) {
			answer.rec = nil
		}
	}
	// A partial cache hit must not mask a failed lookup. A successful
	// parallel wire response can still stand on its own.
	if failure != nil && (a.cached || aaaa.cached) {
		return nil, 0, failure
	}
	option := dns.IPOption{IPv4Enable: a.rec != nil, IPv6Enable: aaaa.rec != nil}
	ips, ttl, err := mergeAt(option, a.rec, aaaa.rec, now)
	if len(ips) == 0 {
		if failure != nil {
			return nil, 0, failure
		}
		if err == errRecordNotFound {
			return nil, 0, dns.ErrEmptyResponse
		}
	} else if ttl == 0 {
		ttl = 1
	}
	return ips, uint32(ttl), err
}

func merge(option dns.IPOption, rec4, rec6 *IPRecord) ([]net.IP, int64, error) {
	return mergeAt(option, rec4, rec6, time.Now())
}

func mergeAt(option dns.IPOption, rec4, rec6 *IPRecord, now time.Time) ([]net.IP, int64, error) {
	if !option.IPv6Enable {
		return rec4.getIPsAt(now)
	}
	if !option.IPv4Enable {
		return rec6.getIPsAt(now)
	}
	if rec4 == nil || rec6 == nil {
		return nil, 0, errRecordNotFound
	}
	ips4, ttl4, err4 := rec4.getIPsAt(now)
	ips6, ttl6, err6 := rec6.getIPsAt(now)
	// An uncacheable negative answer or a transient error has no TTL
	// to contribute to the other family's successful result.
	if err4 != nil && rec4.Expire.IsZero() && err6 == nil {
		ttl4 = ttl6
	}
	if err6 != nil && rec6.Expire.IsZero() && err4 == nil {
		ttl6 = ttl4
	}
	ttl := min(int64(dns.DefaultTTL), ttl4, ttl6)
	if len(ips4)+len(ips6) > 0 {
		ips := make([]net.IP, 0, len(ips4)+len(ips6))
		ips = append(ips, ips4...)
		return append(ips, ips6...), ttl, nil
	}
	if go_errors.Is(err4, err6) || go_errors.Is(err6, dns.ErrEmptyResponse) {
		return nil, ttl, err4
	}
	if go_errors.Is(err4, dns.ErrEmptyResponse) {
		return nil, ttl, err6
	}
	return nil, ttl, errors.Combine(err4, err6)
}
