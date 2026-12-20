package dns

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/task"

	"golang.org/x/net/dns/dnsmessage"
	"golang.org/x/sync/singleflight"
)

const (
	minSizeForEmptyRebuild  = 512
	shrinkAbsoluteThreshold = 10240
	shrinkRatioThreshold    = 0.65
	migrationBatchSize      = 4096
)

// CacheStats counts lookups on one resolver. Hits (including fresh negative
// answers), misses and stale serves are disjoint. Bypasses and background
// refreshes do not count as lookups. UpstreamErrors counts failed family
// requests, including refreshes, independently of the number of waiters.
type CacheStats struct {
	Hits, Misses, StaleServes, UpstreamErrors uint64
}

type cacheCounters struct {
	hits, misses, staleServes, upstreamErrors atomic.Uint64
}

// Diagnostics collects numeric events from the resolvers and hosts tables
// that explicitly opt in. Its zero value is ready to use.
type Diagnostics struct {
	hits, misses, staleServes, evictions, hostsMatches atomic.Uint64
}

// DiagnosticSnapshot counts lookups as in CacheStats. Evictions count removed
// A and AAAA records individually, including zero-lifetime invalidations.
// HostsMatches counts matching top-level lookups, including empty answers.
type DiagnosticSnapshot struct {
	Hits, Misses, StaleServes, Evictions, HostsMatches uint64
}

// Snapshot samples the counters independently.
func (d *Diagnostics) Snapshot() DiagnosticSnapshot {
	return DiagnosticSnapshot{
		Hits:         d.hits.Load(),
		Misses:       d.misses.Load(),
		StaleServes:  d.staleServes.Load(),
		Evictions:    d.evictions.Load(),
		HostsMatches: d.hostsMatches.Load(),
	}
}

// SetDiagnostics attaches d to the running DNS server's static hosts and
// cached resolvers. Pass nil to detach it without clearing its counters.
func (s *DNS) SetDiagnostics(d *Diagnostics) {
	// Serialize competing switches without locking the lookup paths.
	s.Lock()
	defer s.Unlock()
	if s.hosts != nil {
		s.hosts.SetDiagnostics(d)
	}
	for _, client := range s.clients {
		if server, ok := client.server.(CachedNameserver); ok {
			server.getCacheController().SetDiagnostics(d)
		}
	}
}

type CacheController struct {
	name            string
	disableCache    bool
	serveStale      bool
	serveExpiredTTL time.Duration

	ips      map[string]*record
	dirtyips map[string]*record

	sync.RWMutex
	cacheCleanup  *task.Periodic
	highWatermark int
	requestGroup  singleflight.Group
	stats         cacheCounters
	diagnostics   atomic.Pointer[Diagnostics]
}

// SetDiagnostics enables optional counters for this cache. Nil disables them.
// The resolver's existing Stats are independent of this setting.
func (c *CacheController) SetDiagnostics(d *Diagnostics) {
	c.diagnostics.Store(d)
}

func (c *CacheController) recordEvictions(n uint64) {
	if d := c.diagnostics.Load(); d != nil {
		d.evictions.Add(n)
	}
}

// Stats returns a read-only snapshot. Counters are sampled independently.
func (c *CacheController) Stats() CacheStats {
	return CacheStats{
		Hits:           c.stats.hits.Load(),
		Misses:         c.stats.misses.Load(),
		StaleServes:    c.stats.staleServes.Load(),
		UpstreamErrors: c.stats.upstreamErrors.Load(),
	}
}

func NewCacheController(name string, disableCache bool, serveStale bool, serveExpiredTTL uint32) *CacheController {
	c := &CacheController{
		name:            name,
		disableCache:    disableCache,
		serveStale:      serveStale,
		serveExpiredTTL: time.Duration(serveExpiredTTL) * time.Second,
		ips:             make(map[string]*record),
	}

	c.cacheCleanup = &task.Periodic{
		Interval: 300 * time.Second,
		Execute:  c.CacheCleanup,
	}
	return c
}

// Negative answers never participate in optimistic refresh. A zero
// serveExpiredTTL means unlimited stale retention for positive answers.
func (c *CacheController) usable(r *IPRecord, now time.Time) bool {
	if r == nil || r.Expire.IsZero() {
		return false
	}
	if now.Before(r.Expire) {
		return true
	}
	return c.serveStale && len(r.IP) != 0 &&
		(c.serveExpiredTTL == 0 || now.Sub(r.Expire) < c.serveExpiredTTL)
}

// CacheCleanup clears expired items from cache
func (c *CacheController) CacheCleanup() error {
	expiredKeys, err := c.collectExpiredKeys()
	if err != nil {
		return err
	}
	if len(expiredKeys) == 0 {
		return nil
	}
	c.writeAndShrink(expiredKeys)
	return nil
}

func (c *CacheController) collectExpiredKeys() ([]string, error) {
	c.RLock()
	defer c.RUnlock()

	// The new map may be temporarily empty during migration.
	if c.dirtyips != nil {
		return nil, nil
	}
	if len(c.ips) == 0 {
		// Stop while writers are still excluded. Otherwise a new entry can
		// call Start on the dying task and lose its next cleanup.
		if c.cacheCleanup != nil {
			_ = c.cacheCleanup.Close()
		}
		return nil, errors.New("nothing to do. stopping...")
	}

	now := time.Now()

	expiredKeys := make([]string, 0, len(c.ips)/4) // pre-allocate

	for domain, rec := range c.ips {
		if rec == nil || (rec.A == nil && rec.AAAA == nil) ||
			(rec.A != nil && !c.usable(rec.A, now)) ||
			(rec.AAAA != nil && !c.usable(rec.AAAA, now)) {
			expiredKeys = append(expiredKeys, domain)
		}
	}

	return expiredKeys, nil
}

func (c *CacheController) writeAndShrink(expiredKeys []string) {
	c.Lock()
	defer c.Unlock()

	// double check to prevent upper call multiple cleanup tasks
	if c.dirtyips != nil {
		return
	}

	lenBefore := len(c.ips)
	if lenBefore > c.highWatermark {
		c.highWatermark = lenBefore
	}

	now := time.Now()

	var evicted uint64
	for _, domain := range expiredKeys {
		rec := c.ips[domain]
		if rec == nil {
			delete(c.ips, domain) // Discard migration tombstones.
			continue
		}
		// Readers retain records after releasing RLock. Never mutate them.
		next := *rec
		if next.A != nil && !c.usable(next.A, now) {
			next.A = nil
			evicted++
		}
		if next.AAAA != nil && !c.usable(next.AAAA, now) {
			next.AAAA = nil
			evicted++
		}
		if next.A == nil && next.AAAA == nil {
			delete(c.ips, domain)
		} else if next != *rec {
			c.ips[domain] = &next
		}
	}
	if evicted > 0 {
		c.recordEvictions(evicted)
	}

	lenAfter := len(c.ips)

	if lenAfter == 0 {
		if c.highWatermark >= minSizeForEmptyRebuild {
			errors.LogDebug(
				context.Background(), c.name,
				" rebuilding empty cache map to reclaim memory.",
				" size_before_cleanup=", lenBefore,
				" peak_size_before_rebuild=", c.highWatermark,
			)

			c.ips = make(map[string]*record)
			c.highWatermark = 0
		}
		return
	}

	if reductionFromPeak := c.highWatermark - lenAfter; reductionFromPeak > shrinkAbsoluteThreshold &&
		float64(reductionFromPeak) > float64(c.highWatermark)*shrinkRatioThreshold {
		errors.LogDebug(
			context.Background(), c.name,
			" shrinking cache map to reclaim memory.",
			" new_size=", lenAfter,
			" peak_size_before_shrink=", c.highWatermark,
			" reduction_since_peak=", reductionFromPeak,
		)

		c.dirtyips = c.ips
		c.ips = make(map[string]*record, int(float64(lenAfter)*1.1))
		c.highWatermark = lenAfter
		go c.migrate()
	}
}

type migrationEntry struct {
	key   string
	value *record
}

func (c *CacheController) migrate() {
	defer func() {
		if r := recover(); r != nil {
			errors.LogError(context.Background(), c.name, " panic during cache migration: ", r)
			c.Lock()
			c.dirtyips = nil
			// c.ips = make(map[string]*record)
			// c.highWatermark = 0
			c.Unlock()
		}
	}()

	c.RLock()
	dirtyips := c.dirtyips
	c.RUnlock()

	// double check to prevent upper call multiple cleanup tasks
	if dirtyips == nil {
		return
	}

	errors.LogDebug(context.Background(), c.name, " starting background cache migration for ", len(dirtyips), " items")

	batch := make([]migrationEntry, 0, migrationBatchSize)
	for domain, recD := range dirtyips {
		batch = append(batch, migrationEntry{domain, recD})

		if len(batch) >= migrationBatchSize {
			c.flush(batch)
			batch = batch[:0]
			runtime.Gosched()
		}
	}
	if len(batch) > 0 {
		c.flush(batch)
	}

	c.Lock()
	c.dirtyips = nil
	c.Unlock()

	errors.LogDebug(context.Background(), c.name, " cache migration completed")
}

func (c *CacheController) flush(batch []migrationEntry) {
	c.Lock()
	defer c.Unlock()

	for _, dirty := range batch {
		// Writers already copy both families from the old map. A missing
		// family in the new map can be an intentional invalidation.
		if _, exists := c.ips[dirty.key]; !exists {
			c.ips[dirty.key] = dirty.value
		}
	}
}

func (c *CacheController) updateRecord(req *dnsRequest, rep *IPRecord) {
	if c.disableCache || (rep.RCode != dnsmessage.RCodeSuccess && rep.RCode != dnsmessage.RCodeNameError) {
		return
	}

	c.Lock()
	next := record{}
	if old := c.lookupLocked(req.domain); old != nil {
		next = *old
	}
	var family **IPRecord
	switch req.reqType {
	case dnsmessage.TypeA:
		family = &next.A
	case dnsmessage.TypeAAAA:
		family = &next.AAAA
	default:
		c.Unlock()
		return
	}
	// A zero lifetime invalidates only this family. The original response
	// still goes to the caller that triggered the resolution.
	if !c.usable(rep, time.Now()) {
		if *family == nil {
			c.Unlock()
			return
		}
		rep = nil
		c.recordEvictions(1)
	}
	*family = rep
	empty := next.A == nil && next.AAAA == nil
	if empty {
		if c.dirtyips[req.domain] == nil {
			delete(c.ips, req.domain)
			c.Unlock()
			return
		}
		// Hide the old entry from both readers and migration until cleanup.
		c.ips[req.domain] = nil
	} else {
		c.ips[req.domain] = &next
	}
	c.Unlock()

	if empty || !c.serveStale || c.serveExpiredTTL != 0 || (rep != nil && len(rep.IP) == 0) {
		// Another update may have already emptied the cache.
		_ = c.cacheCleanup.Start()
	}
}

func (c *CacheController) lookupLocked(domain string) *record {
	if rec, exists := c.ips[domain]; exists {
		return rec
	}
	return c.dirtyips[domain]
}

func (c *CacheController) findRecords(domain string) *record {
	c.RLock()
	defer c.RUnlock()
	return c.lookupLocked(domain)
}
