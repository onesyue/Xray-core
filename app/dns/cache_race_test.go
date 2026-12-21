package dns

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/features/dns"
	"golang.org/x/net/dns/dnsmessage"
)

func TestCacheCleanupRestart(t *testing.T) {
	if err := new(CacheController).CacheCleanup(); err == nil {
		t.Fatal("empty cache did not signal a stop")
	}
	synctest.Test(t, func(t *testing.T) {
		c := testCache(t, true, 0)
		// Pause an empty sweep between observing the cache and returning
		// its stop signal to the periodic task.
		resume := make(chan struct{})
		c.cacheCleanup.Execute = func() error {
			err := c.CacheCleanup()
			if err != nil {
				<-resume
			}
			return err
		}
		go c.cacheCleanup.Start()
		synctest.Wait()
		c.updateRecord(testRequest(t), &IPRecord{Expire: time.Now().Add(time.Second)})
		close(resume)
		synctest.Wait()
		time.Sleep(c.cacheCleanup.Interval)
		synctest.Wait()
		if c.findRecords(testDomain) != nil {
			t.Fatal("a negative entry outlived its cleanup after a concurrent restart")
		}
	})
}

func TestCanceledLookupCannotOverwriteCache(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := testCache(t, true, 0)
		req := testRequest(t)
		packet := packReply(t, testReply(req))
		release := make(chan struct{})
		s := stubResolver{c, func(ctx context.Context, out chan<- dnsResponse, _ dns.IPOption) error {
			c.sendRequests(ctx, []*dnsRequest{req}, out, "dns", func(context.Context, *dnsRequest) ([]byte, error) {
				<-release
				return packet, nil
			})
			return nil
		}}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			_, _, err := queryIP(ctx, s, testDomain, dns.IPOption{IPv4Enable: true})
			done <- err
		}()
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("lookup returned %v after cancellation", err)
		}
		newer := &IPRecord{RCode: dnsmessage.RCodeNameError, Expire: time.Now().Add(time.Minute)}
		c.updateRecord(req, newer)
		close(release)
		synctest.Wait()
		if rec := c.findRecords(testDomain); rec == nil || rec.A != newer {
			t.Fatal("late positive response replaced a newer negative cache entry")
		}
	})
}

func TestConcurrentLookupFamilies(t *testing.T) {
	var wg sync.WaitGroup
	calls := make(chan dnsmessage.Type, 8)
	releaseA, releaseAAAA := make(chan struct{}), make(chan struct{})
	s := stubResolver{testCache(t, false, 0), func(_ context.Context, out chan<- dnsResponse, opt dns.IPOption) error {
		send := func(qtype dnsmessage.Type) {
			calls <- qtype
			rec := testAnswer(time.Now().Add(time.Minute))
			rec.IP[0][0] = byte(qtype)
			out <- dnsResponse{qtype, rec, nil}
		}
		if opt.IPv4Enable {
			<-releaseA
			send(dnsmessage.TypeA)
		}
		if opt.IPv6Enable {
			<-releaseAAAA
			send(dnsmessage.TypeAAAA)
		}
		return nil
	}}
	aDone := make(chan struct{})
	run := func(opt dns.IPOption) {
		ctx := &waiterContext{Context: t.Context(), joined: make(chan struct{})}
		wg.Go(func() {
			if !opt.IPv6Enable {
				defer close(aDone)
			}
			ips, ttl, err := queryIP(ctx, s, testDomain, opt)
			if err != nil || ttl != 60 || len(ips) == 0 {
				t.Errorf("lookup %+v: %v, TTL %d, %v", opt, ips, ttl, err)
				return
			}
			want := []byte{byte(dnsmessage.TypeA), byte(dnsmessage.TypeAAAA)}
			if !opt.IPv4Enable {
				want = want[1:]
			} else if !opt.IPv6Enable {
				want = want[:1]
			}
			if len(ips) != len(want) {
				t.Errorf("lookup %+v: wrong families %v", opt, ips)
				return
			}
			for i, ip := range ips {
				if ip[0] != want[i] {
					t.Errorf("lookup %+v: mixed responses %v", opt, ips)
				}
				ip[0] = 0 // Each waiter owns its result.
			}
		})
		<-ctx.joined
	}
	dual := dns.IPOption{IPv4Enable: true, IPv6Enable: true}
	run(dns.IPOption{IPv4Enable: true})
	run(dns.IPOption{IPv6Enable: true})
	run(dual)
	close(releaseA)
	<-aDone
	run(dual) // Reuse the published A while AAAA is still in flight.
	close(releaseAAAA)
	wg.Wait()
	if got := len(calls); got != 2 {
		t.Errorf("got %d upstream requests, want one A and one AAAA", got)
	}
}

func TestMergeFetchedExpiry(t *testing.T) {
	now := time.Unix(100, 0)
	fresh := familyResult{rec: testAnswer(now.Add(time.Minute))}
	expired := familyResult{rec: testAnswer(now)}
	negative := familyResult{rec: &IPRecord{Expire: now, RCode: dnsmessage.RCodeNameError}}
	zero := familyResult{rec: testAnswer(time.Time{})}
	for _, tc := range []struct {
		name    string
		stale   bool
		a, aaaa familyResult
		count   int
		ttl     uint32
		wantErr error
	}{
		{"expired A", false, expired, fresh, 1, 60, nil},
		{"expired AAAA", false, fresh, expired, 1, 60, nil},
		{"stale allowed", true, expired, fresh, 2, 1, nil},
		{"negative never stale", true, negative, fresh, 1, 60, nil},
		{"both expired", false, negative, expired, 0, 0, dns.ErrEmptyResponse},
		{"zero TTL delivered once", false, zero, fresh, 2, 1, nil},
	} {
		c := testCache(t, tc.stale, 30)
		ips, ttl, err := c.mergeFetched(tc.a, tc.aaaa, now)
		if len(ips) != tc.count || ttl != tc.ttl || !errors.Is(err, tc.wantErr) {
			t.Errorf("%s: got %d IPs, TTL %d, err %v", tc.name, len(ips), ttl, err)
		}
	}
}
