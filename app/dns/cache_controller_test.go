package dns

import (
	"context"
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/dns"
	"golang.org/x/net/dns/dnsmessage"
)

const testDomain = "cache.test."

type stubResolver struct {
	cache *CacheController
	send  func(context.Context, chan<- dnsResponse, dns.IPOption) error
}

func (s stubResolver) getCacheController() *CacheController { return s.cache }

func (s stubResolver) sendQuery(ctx context.Context, responses chan<- dnsResponse, _ string, opt dns.IPOption) error {
	return s.send(ctx, responses, opt)
}

func testCache(t *testing.T, stale bool, window uint32) *CacheController {
	t.Helper()
	c := NewCacheController("test", false, stale, window)
	t.Cleanup(func() { c.cacheCleanup.Close() })
	return c
}

func testAnswer(expiry time.Time) *IPRecord {
	return &IPRecord{IP: []net.IP{make(net.IP, net.IPv4len)}, Expire: expiry}
}

func TestCacheExpiry(t *testing.T) {
	now := time.Unix(1, 0)
	for _, tc := range []struct {
		name           string
		stale          bool
		window         uint32
		age            time.Duration
		negative, want bool
	}{
		{"fresh", false, 0, -time.Nanosecond, false, true},
		{"exact expiry", false, 0, 0, false, false},
		{"in window", true, 2, 2*time.Second - time.Nanosecond, false, true},
		{"window closed", true, 2, 2 * time.Second, false, false},
		{"large window", true, math.MaxUint32, 3 * time.Hour, false, true},
		{"unlimited", true, 0, 24 * time.Hour, false, true},
		{"negative", true, 0, 0, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testCache(t, tc.stale, tc.window)
			rec := testAnswer(now.Add(-tc.age))
			if tc.negative {
				rec.IP = nil
			}
			if c.usable(rec, now) != tc.want {
				t.Fatal("unexpected cache eligibility")
			}
		})
	}
}

func TestCacheCleanupSnapshot(t *testing.T) {
	c := testCache(t, false, 0)
	d := new(Diagnostics)
	c.SetDiagnostics(d)
	old := &record{A: testAnswer(time.Now().Add(-time.Hour)), AAAA: testAnswer(time.Now().Add(time.Hour))}
	c.ips[testDomain] = old
	snapshot := c.findRecords(testDomain)
	if err := c.CacheCleanup(); err != nil {
		t.Fatal(err)
	}
	got := c.findRecords(testDomain)
	if snapshot.A == nil || got == nil || got.A != nil || got.AAAA != old.AAAA {
		t.Fatal("cleanup mutated a reader's snapshot or lost the live family")
	}
	// Recheck the candidate after a fresh reply races the collection pass.
	c.ips[testDomain] = old
	keys, err := c.collectExpiredKeys()
	if err != nil {
		t.Fatal(err)
	}
	newA := testAnswer(time.Now().Add(time.Hour))
	c.updateRecord(&dnsRequest{domain: testDomain, reqType: dnsmessage.TypeA}, newA)
	c.writeAndShrink(keys)
	if c.findRecords(testDomain).A != newA {
		t.Fatal("fresh replacement was deleted")
	}
	if got := d.Snapshot().Evictions; got != 1 {
		t.Fatalf("evictions = %d, want only the expired family", got)
	}
}

func TestCacheUpdateDuringMigration(t *testing.T) {
	c := testCache(t, true, 0)
	old := &record{A: testAnswer(time.Now().Add(-time.Hour)), AAAA: testAnswer(time.Now().Add(time.Hour))}
	c.dirtyips = map[string]*record{testDomain: old}
	req := &dnsRequest{domain: testDomain, reqType: dnsmessage.TypeA}
	c.updateRecord(req, &IPRecord{RCode: dnsmessage.RCodeServerFailure})
	if c.findRecords(testDomain) != old {
		t.Fatal("failure overwrote stale answer")
	}
	c.updateRecord(req, testAnswer(time.Time{}))
	if c.findRecords(testDomain).AAAA != old.AAAA {
		t.Fatal("sibling disappeared during migration")
	}
	c.migrate()
	if got := c.findRecords(testDomain); got.A != nil || got.AAAA != old.AAAA {
		t.Fatal("migration resurrected invalidated data")
	}
}

func TestCacheInvalidateLastFamilyDuringMigration(t *testing.T) {
	c := testCache(t, true, 0)
	d := new(Diagnostics)
	c.SetDiagnostics(d)
	old := &record{AAAA: testAnswer(time.Now().Add(time.Hour))}
	c.dirtyips = map[string]*record{testDomain: old}
	req := &dnsRequest{domain: testDomain, reqType: dnsmessage.TypeAAAA}
	c.updateRecord(req, testAnswer(time.Time{}))
	if c.findRecords(testDomain) != nil {
		t.Fatal("zero TTL did not hide the old entry immediately")
	}
	c.updateRecord(req, testAnswer(time.Time{}))
	c.migrate()
	if c.findRecords(testDomain) != nil {
		t.Fatal("migration restored an invalidated entry")
	}
	if err := c.CacheCleanup(); err != nil {
		t.Fatal(err)
	}
	if len(c.ips) != 0 || d.Snapshot().Evictions != 1 {
		t.Fatal("cleanup retained or double-counted an invalidated entry")
	}
}

func TestCacheConcurrentEviction(t *testing.T) {
	c := testCache(t, false, 0)
	d := new(Diagnostics)
	c.SetDiagnostics(d)
	fresh := testAnswer(time.Now().Add(time.Hour))
	old := &record{A: testAnswer(time.Now().Add(-time.Hour)), AAAA: fresh}
	c.ips[testDomain] = old
	req := &dnsRequest{domain: testDomain, reqType: dnsmessage.TypeA}
	zero := testAnswer(time.Time{})
	const rounds = 256
	var wg sync.WaitGroup
	wg.Go(func() {
		// Cleanup and invalidation compete to remove the initial A record.
		c.updateRecord(req, zero)
		for range rounds {
			c.updateRecord(req, fresh)
			c.updateRecord(req, zero)
		}
	})
	wg.Go(func() {
		for range rounds {
			if err := c.CacheCleanup(); err != nil {
				t.Error(err)
				return
			}
		}
	})
	for range 4 {
		wg.Go(func() {
			for range rounds {
				if rec := c.findRecords(testDomain); rec == nil || rec.AAAA != fresh {
					t.Error("live sibling lost")
					return
				}
				ips, ttl, err := c.lookupIP(testDomain, dns.IPOption{IPv4Enable: true})
				if err != errRecordNotFound && (err != nil || len(ips) != 1 || ttl <= 0) {
					t.Error("invalid answer during eviction")
					return
				}
				_ = d.Snapshot()
			}
		})
	}
	wg.Wait()
	got := d.Snapshot()
	if got.Evictions != rounds+1 || got.Hits+got.Misses != 4*rounds || got.StaleServes != 0 {
		t.Fatalf("incorrect concurrent totals: %+v", got)
	}
	if old.A == nil || c.findRecords(testDomain).A != nil {
		t.Fatal("eviction modified a snapshot or left a removed answer visible")
	}
}

func TestCacheQueryIsolation(t *testing.T) {
	c := testCache(t, false, 0)
	rec := testAnswer(time.Now().Add(time.Hour))
	c.ips[testDomain] = &record{A: rec}
	failure := errors.New("transport")
	s := stubResolver{c, func(context.Context, chan<- dnsResponse, dns.IPOption) error { return failure }}
	v4 := dns.IPOption{IPv4Enable: true}
	ips, _, err := queryIP(t.Context(), s, testDomain, v4)
	if err != nil || len(ips) != 1 {
		t.Fatal("missing cached answer")
	}
	ips[0][0]++
	ips[0] = nil
	if len(rec.IP[0]) == 0 || rec.IP[0][0] != 0 {
		t.Fatal("caller can mutate shared data")
	}
	for _, option := range []dns.IPOption{{IPv6Enable: true}, {IPv4Enable: true, IPv6Enable: true}} {
		if _, _, err := queryIP(t.Context(), s, testDomain, option); !errors.Is(err, failure) {
			t.Fatal("partial cache entry masked a failed lookup")
		}
	}
	if _, _, err := queryIP(t.Context(), s, testDomain, dns.IPOption{}); !errors.Is(err, dns.ErrEmptyResponse) {
		t.Fatal("empty strategy reached upstream")
	}
}

// Answer only the questions dispatched to this transport. A and AAAA may
// belong to different flights when a concurrent caller needs only one.
func replyResolver(c *CacheController, replies ...dnsResponse) stubResolver {
	return stubResolver{c, func(_ context.Context, out chan<- dnsResponse, opt dns.IPOption) error {
		for _, reply := range replies {
			if (opt.IPv4Enable && reply.qtype == dnsmessage.TypeA) || (opt.IPv6Enable && reply.qtype == dnsmessage.TypeAAAA) {
				out <- reply
			}
		}
		return nil
	}}
}

func TestFetchFamilyErrors(t *testing.T) {
	failure := errors.New("transport")
	dual := dns.IPOption{IPv4Enable: true, IPv6Enable: true}
	for _, tc := range []struct {
		name          string
		first, second dnsResponse
		want          error
	}{
		{"AAAA fails first", dnsResponse{dnsmessage.TypeAAAA, nil, failure}, dnsResponse{dnsmessage.TypeA, testAnswer(time.Now().Add(time.Hour)), nil}, nil},
		{"A fails last", dnsResponse{dnsmessage.TypeAAAA, testAnswer(time.Now().Add(time.Hour)), nil}, dnsResponse{dnsmessage.TypeA, nil, failure}, nil},
		{"missing record", dnsResponse{qtype: dnsmessage.TypeAAAA}, dnsResponse{dnsmessage.TypeA, testAnswer(time.Now().Add(time.Hour)), nil}, nil},
		{"both missing", dnsResponse{qtype: dnsmessage.TypeA}, dnsResponse{qtype: dnsmessage.TypeAAAA}, dns.ErrEmptyResponse},
		{"both fail", dnsResponse{dnsmessage.TypeAAAA, nil, failure}, dnsResponse{dnsmessage.TypeA, nil, failure}, failure},
		{"failure and NODATA", dnsResponse{dnsmessage.TypeAAAA, &IPRecord{}, nil}, dnsResponse{dnsmessage.TypeA, &IPRecord{RCode: dnsmessage.RCodeServerFailure}, nil}, dns.RCodeError(dnsmessage.RCodeServerFailure)},
		{"two NODATA", dnsResponse{dnsmessage.TypeAAAA, &IPRecord{}, nil}, dnsResponse{dnsmessage.TypeA, &IPRecord{}, nil}, dns.ErrEmptyResponse},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := replyResolver(testCache(t, false, 0), tc.first, tc.second)
			ips, _, err := queryIP(t.Context(), s, testDomain, dual)
			if !errors.Is(err, tc.want) || (len(ips) > 0) != (tc.want == nil) {
				t.Fatal("incorrect dual-stack result")
			}
		})
	}
}

// fetch selects on Done after registering with singleflight. This barrier
// lets the test cancel either party only once both have joined.
type waiterContext struct {
	context.Context
	once   sync.Once
	joined chan struct{}
}

func (w *waiterContext) Done() <-chan struct{} {
	w.once.Do(func() { close(w.joined) })
	return w.Context.Done()
}

func TestFetchCanceled(t *testing.T) {
	for _, who := range []string{"leader", "waiter"} {
		t.Run(who, func(t *testing.T) {
			c := testCache(t, false, 0)
			calls := make(chan chan<- dnsResponse, 2)
			s := stubResolver{c, func(_ context.Context, out chan<- dnsResponse, _ dns.IPOption) error {
				calls <- out
				return nil
			}}
			run := func(ctx context.Context) <-chan error {
				done := make(chan error, 1)
				go func() {
					_, _, err := queryIP(ctx, s, testDomain, dns.IPOption{IPv4Enable: true})
					done <- err
				}()
				return done
			}
			ctx, stopLeader := context.WithCancel(t.Context())
			defer stopLeader()
			leader := run(ctx)
			out := <-calls
			ctx, stopWaiter := context.WithCancel(t.Context())
			defer stopWaiter()
			w := &waiterContext{Context: ctx, joined: make(chan struct{})}
			waiter := run(w)
			<-w.joined
			var remaining <-chan error
			if who == "leader" {
				stopLeader()
				if !errors.Is(<-leader, context.Canceled) {
					t.Fatal("leader ignored cancellation")
				}
				out = <-calls
				remaining = waiter
			} else {
				stopWaiter()
				if !errors.Is(<-waiter, context.Canceled) {
					t.Fatal("waiter ignored cancellation")
				}
				remaining = leader
			}
			out <- dnsResponse{dnsmessage.TypeA, testAnswer(time.Now().Add(time.Hour)), nil}
			if err := <-remaining; err != nil {
				t.Fatal("unrelated cancellation propagated")
			}
			if c.Stats() != (CacheStats{Misses: 2}) {
				t.Fatal("cancellation counted as a failure")
			}
		})
	}
}

func TestMergeUncacheableSibling(t *testing.T) {
	dual := dns.IPOption{IPv4Enable: true, IPv6Enable: true}
	fresh := testAnswer(time.Now().Add(time.Hour))
	for _, sibling := range []*IPRecord{{}, {RCode: dnsmessage.RCodeServerFailure}} {
		for _, pair := range [][2]*IPRecord{{fresh, sibling}, {sibling, fresh}} {
			ips, ttl, err := merge(dual, pair[0], pair[1])
			if err != nil || len(ips) != 1 || ttl != dns.DefaultTTL {
				t.Fatal("uncacheable sibling shortened a positive reply")
			}
		}
	}
	if _, ttl, _ := merge(dual, fresh, testAnswer(time.Time{})); ttl != 0 {
		t.Fatal("ignored positive zero TTL")
	}
}

type legacyFakeDNS struct {
	dns.FakeDNSEngine
	invalid bool
}

func (s legacyFakeDNS) GetFakeIPForDomain(string) []net.Address {
	if s.invalid {
		return []net.Address{net.DomainAddress(testDomain), net.IPAddress(make(net.IP, net.IPv4len))}
	}
	return []net.Address{net.IPAddress(make(net.IP, net.IPv4len)), net.IPAddress(make(net.IP, net.IPv6len))}
}

func TestLegacyFakeDNSFamilies(t *testing.T) {
	s := NewFakeDNSServer(legacyFakeDNS{})
	for _, tc := range []struct {
		name   string
		v4, v6 bool
		count  int
	}{
		{"v4", true, false, 1}, {"v6", false, true, 1}, {"both", true, true, 2}, {"none", false, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ips, _, err := s.QueryIP(t.Context(), testDomain, dns.IPOption{IPv4Enable: tc.v4, IPv6Enable: tc.v6})
			if len(ips) != tc.count || (tc.count == 0 && !errors.Is(err, dns.ErrEmptyResponse)) || (tc.count > 0 && err != nil) {
				t.Fatal("wrong family count")
			}
			if tc.count == 1 && (ips[0].To4() != nil) != tc.v4 {
				t.Fatal("wrong address family")
			}
		})
	}
}

func TestDNSDiagnosticsDisabledAllocations(t *testing.T) {
	c := testCache(t, true, 0)
	s := &DNS{hosts: &StaticHosts{}, clients: []*Client{{server: &TCPNameServer{cacheController: c}}}}
	c.ips[testDomain] = &record{
		A:    testAnswer(time.Now().Add(time.Hour)),
		AAAA: testAnswer(time.Now().Add(-time.Hour)),
	}
	if c.diagnostics.Load() != nil || s.hosts.diagnostics.Load() != nil {
		t.Fatal("diagnostics enabled by default")
	}
	// Measure the cache read and the hooks separately from DNS logging,
	// caller-owned result copies and the hosts matcher's result slice.
	events := func() {
		_, _, _ = c.lookupIP(testDomain, dns.IPOption{IPv4Enable: true})
		_, _, _ = c.lookupIP(testDomain, dns.IPOption{IPv6Enable: true})
		_, _, _ = c.lookupIP("missing.test.", dns.IPOption{IPv4Enable: true})
		c.recordEvictions(1)
		s.hosts.recordMatch()
	}
	if n := testing.AllocsPerRun(1000, events); n != 0 {
		t.Fatalf("disabled diagnostics allocated %v times per run", n)
	}
	d := new(Diagnostics)
	s.SetDiagnostics(d)
	events()
	s.SetDiagnostics(nil)
	events()
	want := DiagnosticSnapshot{Hits: 1, Misses: 1, StaleServes: 1, Evictions: 1, HostsMatches: 1}
	if got := d.Snapshot(); got != want {
		t.Fatalf("diagnostics after detach = %+v, want %+v", got, want)
	}
}

func TestCacheStats(t *testing.T) {
	c := testCache(t, true, 90)
	d := new(Diagnostics)
	c.SetDiagnostics(d)
	v4 := dns.IPOption{IPv4Enable: true}
	initial := c.Stats()
	negative := &IPRecord{RCode: dnsmessage.RCodeNameError, Expire: time.Now().Add(time.Hour)}
	c.ips[testDomain] = &record{A: negative}
	s := stubResolver{c, func(_ context.Context, out chan<- dnsResponse, _ dns.IPOption) error {
		out <- dnsResponse{dnsmessage.TypeA, &IPRecord{RCode: dnsmessage.RCodeServerFailure}, nil}
		return nil
	}}
	if _, _, err := queryIP(t.Context(), s, testDomain, v4); !errors.Is(err, dns.RCodeError(dnsmessage.RCodeNameError)) {
		t.Fatal("fresh negative miss")
	}
	c.ips[testDomain] = &record{A: &IPRecord{Expire: time.Now().Add(-time.Second)}}
	if _, _, err := queryIP(t.Context(), s, testDomain, v4); !errors.Is(err, dns.RCodeError(dnsmessage.RCodeServerFailure)) {
		t.Fatal("served stale negative")
	}
	refresh := make(chan context.Context, 1)
	s.send = func(ctx context.Context, out chan<- dnsResponse, _ dns.IPOption) error {
		refresh <- ctx
		out <- dnsResponse{dnsmessage.TypeA, nil, errors.New("transport")}
		return nil
	}
	c.ips[testDomain] = &record{A: testAnswer(time.Now().Add(-time.Second))}
	if ips, ttl, err := queryIP(t.Context(), s, testDomain, v4); err != nil || ttl != 1 || len(ips) != 1 {
		t.Fatal("optimistic answer lost")
	}
	<-(<-refresh).Done()
	if initial != (CacheStats{}) || c.Stats() != (CacheStats{Hits: 1, Misses: 1, StaleServes: 1, UpstreamErrors: 2}) {
		t.Fatal("incorrect snapshot")
	}
	if got := d.Snapshot(); got != (DiagnosticSnapshot{Hits: 1, Misses: 1, StaleServes: 1}) {
		t.Fatalf("incorrect lookup diagnostics: %+v", got)
	}
}

func TestCacheStatsBypass(t *testing.T) {
	c := NewCacheController("test", true, false, 0)
	d := new(Diagnostics)
	c.SetDiagnostics(d)
	s := replyResolver(c,
		dnsResponse{dnsmessage.TypeA, &IPRecord{RCode: dnsmessage.RCodeNameError}, nil},
		dnsResponse{dnsmessage.TypeAAAA, &IPRecord{}, nil},
	)
	_, _, _ = queryIP(t.Context(), s, testDomain, dns.IPOption{IPv4Enable: true, IPv6Enable: true})
	if c.Stats() != (CacheStats{}) || d.Snapshot() != (DiagnosticSnapshot{}) {
		t.Fatal("bypass or negative answer counted as a miss or failure")
	}
}

func TestCacheStatsConcurrent(t *testing.T) {
	c := testCache(t, false, 0)
	c.ips[testDomain] = &record{A: testAnswer(time.Now().Add(time.Hour))}
	s := stubResolver{cache: c}
	server := &DNS{hosts: &StaticHosts{}, clients: []*Client{{server: &TCPNameServer{cacheController: c}}}}
	var first, second Diagnostics
	server.SetDiagnostics(&first)
	var wg sync.WaitGroup
	for _, d := range []*Diagnostics{&first, &second} {
		wg.Go(func() {
			for range 100 {
				server.SetDiagnostics(d)
			}
		})
	}
	for range 32 {
		wg.Go(func() {
			_, _, _ = queryIP(t.Context(), s, testDomain, dns.IPOption{IPv4Enable: true})
			_ = c.Stats()
		})
	}
	wg.Wait()
	if c.Stats() != (CacheStats{Hits: 32}) {
		t.Fatal("concurrent hits lost")
	}
	if first.Snapshot().Hits+second.Snapshot().Hits != 32 || c.diagnostics.Load() != server.hosts.diagnostics.Load() {
		t.Fatal("concurrent diagnostics switches lost hits or split the server's counters")
	}
}

func TestLegacyFakeDNSInvalidAnswer(t *testing.T) {
	s := NewFakeDNSServer(legacyFakeDNS{invalid: true})
	if ips, _, err := s.QueryIP(t.Context(), testDomain, dns.IPOption{IPv4Enable: true}); err == nil || len(ips) != 0 {
		t.Fatal("invalid output passed filtering")
	}
}
