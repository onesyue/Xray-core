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
			if err == nil {
				c.updateRecord(req, rec)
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
			go pull(ctx, s, fqdn, option)
			return cloneIPs(ips), 1, err
		}
	}

	return fetch(ctx, s, fqdn, option)
}

func pull(ctx context.Context, s CachedNameserver, fqdn string, option dns.IPOption) {
	nctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 8*time.Second)
	defer cancel()

	fetch(nctx, s, fqdn, option)
}

func fetch(ctx context.Context, s CachedNameserver, fqdn string, option dns.IPOption) ([]net.IP, uint32, error) {
	key := fqdn
	switch {
	case option.IPv4Enable && option.IPv6Enable:
		key = key + "46"
	case option.IPv4Enable:
		key = key + "4"
	case option.IPv6Enable:
		key = key + "6"
	}

	for retry := false; ; retry = true {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		done := s.getCacheController().requestGroup.DoChan(key, func() (any, error) {
			ret := doFetch(ctx, s, fqdn, option)
			return ret, ctx.Err()
		})
		select {
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		case v := <-done:
			ret := v.Val.(result)
			// If the caller that started a shared lookup left, let a live
			// waiter take ownership once, within its own deadline.
			if !retry && v.Shared && v.Err != nil && ret.error != nil && ctx.Err() == nil {
				continue
			}
			return cloneIPs(ret.ips), ret.ttl, ret.error
		}
	}
}

type result struct {
	ips []net.IP
	ttl uint32
	error
}

func doFetch(ctx context.Context, s CachedNameserver, fqdn string, option dns.IPOption) result {
	start := time.Now()
	cache := s.getCacheController()
	// Both workers must be able to finish even if their caller cancels.
	responses := make(chan dnsResponse, 2)
	if err := s.sendQuery(ctx, responses, fqdn, option); err != nil {
		return result{error: err}
	}

	var rec4, rec6 *IPRecord
	var failure error
	pending := 1
	if option.IPv4Enable && option.IPv6Enable {
		pending++
	}
	for ; pending > 0; pending-- {
		select {
		case <-ctx.Done():
			if ctx.Err() == context.DeadlineExceeded {
				cache.stats.upstreamErrors.Add(uint64(pending))
			}
			return result{error: ctx.Err()}
		case response := <-responses:
			if response.err != nil {
				if ctx.Err() != context.Canceled && !go_errors.Is(response.err, context.Canceled) {
					cache.stats.upstreamErrors.Add(1)
				}
				failure = response.err
				continue
			}
			if code := response.rec.RCode; code != dnsmessage.RCodeSuccess && code != dnsmessage.RCodeNameError {
				cache.stats.upstreamErrors.Add(1)
			}
			if response.qtype == dnsmessage.TypeA {
				rec4 = response.rec
			} else {
				rec6 = response.rec
			}
		}
	}

	// A missing family means a miss during cache lookup, but an actual
	// transport failure must not hide a successful parallel reply.
	option.IPv4Enable = rec4 != nil
	option.IPv6Enable = rec6 != nil
	ips, ttl, err := merge(option, rec4, rec6)
	if len(ips) == 0 && failure != nil {
		err = failure
	}
	var rTTL uint32
	if ttl > 0 {
		rTTL = uint32(ttl)
	} else if len(ips) > 0 {
		// The first reply can expire while waiting for the other family.
		rTTL = 1
	}
	log.Record(&log.DNSLog{Server: cache.name, Domain: fqdn, Result: ips, Status: log.DNSQueried, Elapsed: time.Since(start), Error: err})
	return result{ips, rTTL, err}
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
