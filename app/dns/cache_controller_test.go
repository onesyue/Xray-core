package dns

import (
	"context"
	"sync"
	"testing"
	"time"

	"golang.org/x/net/dns/dnsmessage"
)

func TestCacheCleanupRetainedRecord(t *testing.T) {
	c := NewCacheController("test", false, false, 0)
	const domain = "cache.test."
	expired := &IPRecord{Expire: time.Now().Add(-time.Minute)}
	fresh := &IPRecord{Expire: time.Now().Add(time.Hour)}
	c.ips[domain] = &record{A: expired, AAAA: fresh}
	held := c.findRecords(domain)
	if err := c.CacheCleanup(); err != nil {
		t.Fatal(err)
	}
	if held.A != expired || held.AAAA != fresh {
		t.Fatal("cleanup changed a record held by a reader")
	}
	if got := c.findRecords(domain); got == nil || got.A != nil || got.AAAA != fresh {
		t.Fatalf("unexpected remaining record %+v", got)
	}
}

func TestCacheMigrationPreservesBothFamilies(t *testing.T) {
	const domain = "migrate.test."
	c := NewCacheController("test", false, false, 0)
	defer c.cacheCleanup.Close()
	old := &record{A: &IPRecord{}, AAAA: &IPRecord{Expire: time.Now().Add(time.Hour)}}
	c.dirtyips = map[string]*record{domain: old}
	fresh := &IPRecord{Expire: time.Now().Add(time.Hour)}
	c.updateRecord(&dnsRequest{domain: domain, reqType: dnsmessage.TypeA, start: time.Now()}, fresh)
	check := func() {
		t.Helper()
		if got := c.findRecords(domain); got == nil || got.A != fresh || got.AAAA != old.AAAA {
			t.Fatalf("lost a record during migration: %+v", got)
		}
	}
	check()
	before := c.Stats()
	c.migrate()
	check()
	after := c.Stats()
	if before.Entries != 1 || before.MigrationEntries != 1 || after.Entries != 1 || after.MigrationEntries != 0 {
		t.Fatalf("unexpected migration snapshots: %+v, %+v", before, after)
	}
}

func TestCacheConcurrentCleanup(t *testing.T) {
	c := NewCacheController("test", false, false, 0)
	defer c.cacheCleanup.Close()
	req := &dnsRequest{domain: "concurrent.test.", reqType: dnsmessage.TypeA, start: time.Now()}
	fresh := &IPRecord{Expire: time.Now().Add(time.Hour)}
	expired := &IPRecord{Expire: time.Now().Add(-time.Minute)}
	c.ips[req.domain] = &record{AAAA: fresh}
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 100 {
			c.updateRecord(req, expired)
			c.updateRecord(req, fresh)
		}
	})
	wg.Go(func() {
		for range 100 {
			if err := c.CacheCleanup(); err != nil {
				t.Error(err)
				return
			}
		}
	})
	for range 1000 {
		if stats := c.Stats(); stats.Entries != 1 || stats.HighWatermark != 1 || stats.Disabled {
			t.Errorf("unexpected statistics %+v", stats)
			break
		}
		got := c.findRecords(req.domain)
		if got == nil || got.AAAA != fresh || (got.A != nil && got.A != fresh && got.A != expired) {
			t.Errorf("unexpected record %+v", got)
			break
		}
	}
	wg.Wait()
	if got := c.findRecords(req.domain); got == nil || got.A != fresh || got.AAAA != fresh {
		t.Fatalf("cleanup removed a refresh: %+v", got)
	}
}

func TestCacheLargeStaleWindow(t *testing.T) {
	c := NewCacheController("test", false, true, 1<<32-1)
	c.ips["stale.test."] = &record{A: &IPRecord{Expire: time.Now().Add(-time.Hour)}}
	if err := c.CacheCleanup(); err != nil {
		t.Fatal(err)
	}
	if c.findRecords("stale.test.") == nil {
		t.Fatal("large stale window overflowed during cleanup")
	}
}

func TestCacheCanceledUpdate(t *testing.T) {
	c := NewCacheController("test", false, false, 0)
	defer c.cacheCleanup.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req := &dnsRequest{domain: "late.test.", reqType: dnsmessage.TypeA, start: time.Now()}
	sub := c.pub.Subscribe(req.domain + "4")
	defer sub.Close()
	done := make(chan struct{})
	c.Lock()
	go func() {
		defer close(done)
		c.updateRecordContext(ctx, req, &IPRecord{Expire: time.Now().Add(time.Minute)})
	}()
	cancel()
	c.Unlock()
	<-done
	if got := c.findRecords(req.domain); got != nil {
		t.Fatal("canceled request populated the cache")
	}
	select {
	case <-sub.Wait():
		t.Fatal("canceled request published a late response")
	default:
	}
}
