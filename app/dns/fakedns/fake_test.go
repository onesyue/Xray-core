package fakedns

import (
	"fmt"
	"math"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/net"
)

func startPool(t *testing.T, cidr string, size int64) *Holder {
	t.Helper()
	h := &Holder{config: &FakeDnsPool{IpPool: cidr, LruSize: size}}
	if err := h.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	return h
}

func TestPoolCapacityBoundaries(t *testing.T) {
	for _, tc := range []struct {
		cidr   string
		size   int64
		wantOK bool
	}{
		{"192.0.2.1/32", 1, false},
		{"192.0.2.1/31", -1<<32 + 1, false},
		{"192.0.2.1/31", 1, true},
		{"2001:db8::/128", 1, false},
		{"2001:db8::/127", 1, true},
		{"2001:db8::/127", 2, false},
		{"2001:db8::/66", 1 << 62, false},
		{"2001:db8::/65", math.MaxInt, true},
		{"2001:db8::/64", math.MaxInt, true},
		{"::fffe:0:0/95", 1 << 32, false},
		{"::/0", math.MaxInt, true},
	} {
		t.Run(tc.cidr, func(t *testing.T) {
			h := Holder{config: &FakeDnsPool{IpPool: tc.cidr, LruSize: tc.size}}
			err := h.Start()
			if (err == nil) != tc.wantOK {
				t.Fatalf("Start with capacity %d returned %v, want success %t", tc.size, err, tc.wantOK)
			}
		})
	}
}

func TestPoolSkipsMappedIPv4(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Seed the cursor at the start of the mapped /96 in this /95.
		const mappedOffset = 1 << 32
		delta := (mappedOffset - time.Now().UnixMilli()) & (1<<33 - 1)
		time.Sleep(time.Duration(delta) * time.Millisecond)
		h := startPool(t, "::fffe:0:0/95", 2)
		for _, name := range []string{"a.test", "b.test"} {
			got := h.GetFakeIPForDomain3(name, false, true)
			if len(got) != 1 || !got[0].Family().IsIPv6() || !h.IsIPInIPPool(got[0]) || h.GetDomainFromFakeDNS(got[0]) != name {
				t.Fatalf("invalid IPv6 mapping for %q: %v", name, got)
			}
		}
	})
}

func TestPoolEvictionAndReuse(t *testing.T) {
	for _, hit := range []string{"forward", "reverse"} {
		t.Run(hit, func(t *testing.T) {
			h := startPool(t, "192.0.2.3/30", 3)
			a := h.GetFakeIPForDomain("a.test")[0]
			b := h.GetFakeIPForDomain("b.test")[0]
			c := h.GetFakeIPForDomain("c.test")[0]
			if hit == "forward" {
				h.GetFakeIPForDomain("a.test")
			} else {
				h.GetDomainFromFakeDNS(a)
			}
			d := h.GetFakeIPForDomain("d.test")[0]
			if got := h.GetDomainFromFakeDNS(b); got != "" {
				t.Fatalf("evicted address still resolves to %q", got)
			}
			if e := h.GetFakeIPForDomain("e.test")[0]; e != b || h.GetDomainFromFakeDNS(b) != "e.test" {
				t.Fatal("released address was not reused with its new domain")
			}
			if h.GetDomainFromFakeDNS(c) != "" {
				t.Fatal("expected C to be evicted after B")
			}
			// Finding B's free slot required probing A. A is still the oldest.
			h.GetFakeIPForDomain("f.test")
			if h.GetDomainFromFakeDNS(a) != "" || h.GetDomainFromFakeDNS(d) != "d.test" {
				t.Fatal("probing occupied addresses changed eviction order")
			}
		})
	}
}

func TestPoolLookupMisses(t *testing.T) {
	h := &Holder{config: &FakeDnsPool{IpPool: "192.0.2.0/31", LruSize: 1}}
	addr := net.ParseAddress("192.0.2.1")
	if h.IsIPInIPPool(addr) || h.GetDomainFromFakeDNS(addr) != "" || len(h.GetFakeIPForDomain("a.test")) != 0 {
		t.Fatal("unstarted pool answered a lookup")
	}
	if err := h.Start(); err != nil {
		t.Fatal(err)
	}
	a := h.GetFakeIPForDomain("a.test")[0]
	for _, invalid := range []net.Address{nil, net.DomainAddress("a.test"), net.ParseAddress("192.0.2.2")} {
		if h.IsIPInIPPool(invalid) || h.GetDomainFromFakeDNS(invalid) != "" {
			t.Fatalf("unexpected match for %v", invalid)
		}
	}
	if len(h.GetFakeIPForDomain("")) != 0 || len(h.GetFakeIPForDomain3("b.test", false, true)) != 0 ||
		len(h.GetFakeIPForDomain3("b.test", false, false)) != 0 || h.GetDomainFromFakeDNS(a) != "a.test" {
		t.Fatal("invalid or excluded lookup allocated an address")
	}
}

func TestMultiPoolRejectsInvalidSet(t *testing.T) {
	first := &FakeDnsPool{IpPool: "192.0.2.1/30", LruSize: 2}
	for _, tc := range []struct {
		name   string
		config *FakeDnsPoolMulti
	}{
		{"nil", nil},
		{"empty", &FakeDnsPoolMulti{}},
		{"nil element", &FakeDnsPoolMulti{Pools: []*FakeDnsPool{first, nil}}},
		{"overlap", &FakeDnsPoolMulti{Pools: []*FakeDnsPool{first, {IpPool: "192.0.2.2/31", LruSize: 1}}}},
		{"mapped overlap", &FakeDnsPoolMulti{Pools: []*FakeDnsPool{first, {IpPool: "::ffff:192.0.2.0/126", LruSize: 1}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, err := NewFakeDNSHolderMulti(tc.config)
			if err != nil {
				return
			}
			if err := h.Start(); err == nil {
				t.Fatal("invalid pool set started")
			}
			if got := h.GetFakeIPForDomain("a.test"); len(got) != 0 {
				t.Fatalf("partially started pool returned %v", got)
			}
		})
	}
}

func TestConcurrentPoolLookups(t *testing.T) {
	h, err := NewFakeDNSHolderMulti(&FakeDnsPoolMulti{Pools: []*FakeDnsPool{
		{IpPool: "::ffff:192.0.2.0/126", LruSize: 3},
		{IpPool: "2001:db8::/126", LruSize: 3},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := h.Close(); err != nil {
			t.Error(err)
		}
	})
	want := h.GetFakeIPForDomain("same.test")
	if len(want) != 2 || !want[0].Family().IsIPv4() || !want[1].Family().IsIPv6() {
		t.Fatalf("unexpected dual-stack result %v", want)
	}
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			if err := h.Start(); err != nil {
				t.Error(err)
				return
			}
			for range 16 {
				got := h.GetFakeIPForDomain3("same.test", i%2 == 0, i%2 != 0)
				if len(got) != 1 || got[0] != want[i%2] || !h.IsIPInIPPool(got[0]) || h.GetDomainFromFakeDNS(got[0]) != "same.test" {
					t.Errorf("inconsistent shared mapping %v", got)
					return
				}
			}
		})
	}
	wg.Wait()
	for i := range 16 {
		wg.Go(func() {
			for j := range 16 {
				got := h.GetFakeIPForDomain(fmt.Sprintf("%d-%d.test", i, j))
				if len(got) != 2 || !h.IsIPInIPPool(got[0]) || !h.IsIPInIPPool(got[1]) {
					t.Errorf("invalid result during eviction: %v", got)
					return
				}
				// Another writer may already have evicted or reassigned the address.
				h.GetDomainFromFakeDNS(got[i%2])
			}
		})
	}
	wg.Wait()
}
