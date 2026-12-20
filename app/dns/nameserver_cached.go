package dns

import (
	"context"
	go_errors "errors"
	"time"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/dns"
)

type CachedNameserver interface {
	getCacheController() *CacheController

	sendQuery(ctx context.Context, noResponseErrCh chan<- error, fqdn string, option dns.IPOption)
}

// SnapshotCache reads the cache statistics of a running name server on demand.
func SnapshotCache(s CachedNameserver) CacheStats {
	return s.getCacheController().Stats()
}

// queryIP is called from dns.Server->queryIPTimeout
func queryIP(ctx context.Context, s CachedNameserver, domain string, option dns.IPOption) ([]net.IP, uint32, error) {
	fqdn := Fqdn(domain)

	cache := s.getCacheController()
	if !cache.disableCache {
		if rec := cache.findRecords(fqdn); rec != nil {
			ips, ttl, err := merge(option, rec.A, rec.AAAA)
			if !go_errors.Is(err, errRecordNotFound) {
				if ttl > 0 {
					errors.LogDebugInner(ctx, err, cache.name, " cache HIT ", fqdn, " -> ", ips)
					log.Record(&log.DNSLog{Server: cache.name, Domain: fqdn, Result: ips, Status: log.DNSCacheHit, Elapsed: 0, Error: err})
					return cloneIPs(ips), uint32(ttl), err
				}
				if cache.serveStale && (cache.serveExpiredTTL == 0 || cache.serveExpiredTTL < int64(ttl)) {
					errors.LogDebugInner(ctx, err, cache.name, " cache OPTIMISTE ", fqdn, " -> ", ips)
					log.Record(&log.DNSLog{Server: cache.name, Domain: fqdn, Result: ips, Status: log.DNSCacheOptimiste, Elapsed: 0, Error: err})
					go pull(ctx, s, fqdn, option)
					return cloneIPs(ips), 1, err
				}
			}
		}
	} else {
		errors.LogDebug(ctx, "DNS cache is disabled. Querying IP for ", fqdn, " at ", cache.name)
	}

	ips, ttl, err := fetch(ctx, s, fqdn, option)
	return cloneIPs(ips), ttl, err
}

// Both cache hits and singleflight results may be shared by other callers.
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

	group := &s.getCacheController().requestGroup
	for retry := false; ; retry = true {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		// A waiter's deadline is independent of the caller running the query.
		ch := group.DoChan(key, func() (any, error) {
			ret := doFetch(ctx, s, fqdn, option)
			return ret, ctx.Err()
		})
		select {
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		case v := <-ch:
			if err := ctx.Err(); err != nil {
				return nil, 0, err
			}
			if v.Err != nil {
				// The owner canceled. Live waiters can coalesce once more.
				if v.Shared && !retry {
					continue
				}
				return nil, 0, v.Err
			}
			ret := v.Val.(result)
			return ret.ips, ret.ttl, ret.error
		}
	}
}

type result struct {
	ips []net.IP
	ttl uint32
	error
}

func doFetch(ctx context.Context, s CachedNameserver, fqdn string, option dns.IPOption) result {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	sub4, sub6 := s.getCacheController().registerSubscribers(fqdn, option)
	defer closeSubscribers(sub4, sub6)

	noResponseErrCh := make(chan error, 2)
	var ch4, ch6 <-chan any
	pending := 0
	if sub4 != nil {
		ch4 = sub4.Wait()
		pending++
	}
	if sub6 != nil {
		ch6 = sub6.Wait()
		pending++
	}

	start := time.Now()
	s.sendQuery(ctx, noResponseErrCh, fqdn, option)

	// Transport failures are not tagged with a family. Wait for either
	// subscription so a failed AAAA request cannot strand an A answer.
	var rec4, rec6 *IPRecord
	var errs []error
	for ; pending > 0; pending-- {
		select {
		case <-ctx.Done():
			return result{error: ctx.Err()}
		case err := <-noResponseErrCh:
			errs = append(errs, err)
		case msg := <-ch4:
			rec4 = msg.(*IPRecord)
			ch4 = nil
		case msg := <-ch6:
			rec6 = msg.(*IPRecord)
			ch6 = nil
		}
	}

	if len(errs) != 0 {
		// Only an address can satisfy a partial query. An empty or negative
		// answer for one family says nothing about the failed family.
		if ips, _, _ := rec4.getIPs(); len(ips) > 0 {
			option.IPv6Enable = false
		} else if ips, _, _ := rec6.getIPs(); len(ips) > 0 {
			option.IPv4Enable = false
		}
	}
	ips, ttl, err := merge(option, rec4, rec6, errs...)
	var rTTL uint32
	if ttl > 0 {
		rTTL = uint32(ttl)
	} else if ttl == 0 && go_errors.Is(err, errRecordNotFound) {
		rTTL = 0
	} else { // edge case: where a fast rep's ttl expires during the rtt of a slower, parallel query
		rTTL = 1
	}

	log.Record(&log.DNSLog{Server: s.getCacheController().name, Domain: fqdn, Result: ips, Status: log.DNSQueried, Elapsed: time.Since(start), Error: err})
	return result{ips, rTTL, err}
}

func merge(option dns.IPOption, rec4 *IPRecord, rec6 *IPRecord, errs ...error) ([]net.IP, int32, error) {
	var allIPs []net.IP
	var rTTL int32 = dns.DefaultTTL

	mergeReq := option.IPv4Enable && option.IPv6Enable

	if option.IPv4Enable {
		ips, ttl, err := rec4.getIPs() // it's safe
		if !mergeReq || go_errors.Is(err, errRecordNotFound) {
			return ips, ttl, err
		}
		if ttl < rTTL {
			rTTL = ttl
		}
		if len(ips) > 0 {
			allIPs = append(allIPs, ips...)
		} else {
			errs = append(errs, err)
		}
	}

	if option.IPv6Enable {
		ips, ttl, err := rec6.getIPs() // it's safe
		if !mergeReq || go_errors.Is(err, errRecordNotFound) {
			return ips, ttl, err
		}
		if ttl < rTTL {
			rTTL = ttl
		}
		if len(ips) > 0 {
			allIPs = append(allIPs, ips...)
		} else {
			errs = append(errs, err)
		}
	}

	if len(allIPs) > 0 {
		return allIPs, rTTL, nil
	}
	if len(errs) == 2 && go_errors.Is(errs[0], errs[1]) {
		return nil, rTTL, errs[0]
	}
	return nil, rTTL, errors.Combine(errs...)
}
