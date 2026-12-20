package fakedns

import (
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/uuid"
	"github.com/xtls/xray-core/features/dns"
	"golang.org/x/sync/errgroup"
)

var ipPrefix = "198.1"

func TestNewFakeDnsHolder(_ *testing.T) {
	_, err := NewFakeDNSHolder()
	common.Must(err)
}

func TestFakeDnsHolderCreateMapping(t *testing.T) {
	fkdns, err := NewFakeDNSHolder()
	common.Must(err)

	addr := fkdns.GetFakeIPForDomain("fakednstest.example.com")
	assert.Equal(t, ipPrefix, addr[0].IP().String()[0:len(ipPrefix)])
}

func TestFakeDnsHolderCreateMappingMany(t *testing.T) {
	fkdns, err := NewFakeDNSHolder()
	common.Must(err)

	addr := fkdns.GetFakeIPForDomain("fakednstest.example.com")
	assert.Equal(t, ipPrefix, addr[0].IP().String()[0:len(ipPrefix)])

	addr2 := fkdns.GetFakeIPForDomain("fakednstest2.example.com")
	assert.Equal(t, ipPrefix, addr2[0].IP().String()[0:len(ipPrefix)])
	assert.NotEqual(t, addr[0].IP().String(), addr2[0].IP().String())
}

func TestFakeDnsHolderCreateMappingManyAndResolve(t *testing.T) {
	fkdns, err := NewFakeDNSHolder()
	common.Must(err)

	addr := fkdns.GetFakeIPForDomain("fakednstest.example.com")
	addr2 := fkdns.GetFakeIPForDomain("fakednstest2.example.com")

	{
		result := fkdns.GetDomainFromFakeDNS(addr[0])
		assert.Equal(t, "fakednstest.example.com", result)
	}

	{
		result := fkdns.GetDomainFromFakeDNS(addr2[0])
		assert.Equal(t, "fakednstest2.example.com", result)
	}
}

func TestFakeDnsHolderCreateMappingManySingleDomain(t *testing.T) {
	fkdns, err := NewFakeDNSHolder()
	common.Must(err)

	addr := fkdns.GetFakeIPForDomain("fakednstest.example.com")
	addr2 := fkdns.GetFakeIPForDomain("fakednstest.example.com")
	assert.Equal(t, addr[0].IP().String(), addr2[0].IP().String())
}

func TestGetFakeIPForDomainConcurrently(t *testing.T) {
	fkdns, err := NewFakeDNSHolder()
	common.Must(err)

	total := 200
	addr := make([][]net.Address, total)
	var errg errgroup.Group
	for i := 0; i < total; i++ {
		errg.Go(testGetFakeIP(i, addr, fkdns))
	}
	errg.Wait()
	for i := 0; i < total; i++ {
		for j := i + 1; j < total; j++ {
			assert.NotEqual(t, addr[i][0].IP().String(), addr[j][0].IP().String())
		}
	}
}

func testGetFakeIP(index int, addr [][]net.Address, fkdns *Holder) func() error {
	return func() error {
		addr[index] = fkdns.GetFakeIPForDomain("fakednstest" + strconv.Itoa(index) + ".example.com")
		return nil
	}
}

func TestFakeDnsHolderCreateMappingAndRollOver(t *testing.T) {
	fkdns, err := NewFakeDNSHolderConfigOnly(&FakeDnsPool{
		IpPool:  dns.FakeIPv4Pool,
		LruSize: 256,
	})
	common.Must(err)

	err = fkdns.Start()

	common.Must(err)

	addr := fkdns.GetFakeIPForDomain("fakednstest.example.com")
	addr2 := fkdns.GetFakeIPForDomain("fakednstest2.example.com")

	for i := 0; i <= 8192; i++ {
		{
			result := fkdns.GetDomainFromFakeDNS(addr[0])
			assert.Equal(t, "fakednstest.example.com", result)
		}

		{
			result := fkdns.GetDomainFromFakeDNS(addr2[0])
			assert.Equal(t, "fakednstest2.example.com", result)
		}

		{
			uuid := uuid.New()
			domain := uuid.String() + ".fakednstest.example.com"
			tempAddr := fkdns.GetFakeIPForDomain(domain)
			rsaddr := tempAddr[0].IP().String()

			result := fkdns.GetDomainFromFakeDNS(net.ParseAddress(rsaddr))
			assert.Equal(t, domain, result)
		}
	}
}

func TestFakeDNSMulti(t *testing.T) {
	fakeMulti, err := NewFakeDNSHolderMulti(
		&FakeDnsPoolMulti{
			Pools: []*FakeDnsPool{{
				IpPool:  "240.0.0.0/12",
				LruSize: 256,
			}, {
				IpPool:  "fddd:c5b4:ff5f:f4f0::/64",
				LruSize: 256,
			}},
		},
	)
	common.Must(err)

	err = fakeMulti.Start()

	common.Must(err)

	assert.Nil(t, err, "Should not throw error")
	_ = fakeMulti

	t.Run("checkInRange", func(t *testing.T) {
		t.Run("ipv4", func(t *testing.T) {
			inPool := fakeMulti.IsIPInIPPool(net.IPAddress([]byte{240, 0, 0, 5}))
			assert.True(t, inPool)
		})
		t.Run("ipv6", func(t *testing.T) {
			ip, err := net.ResolveIPAddr("ip", "fddd:c5b4:ff5f:f4f0::5")
			assert.Nil(t, err)
			inPool := fakeMulti.IsIPInIPPool(net.IPAddress(ip.IP))
			assert.True(t, inPool)
		})
		t.Run("ipv4_inverse", func(t *testing.T) {
			inPool := fakeMulti.IsIPInIPPool(net.IPAddress([]byte{241, 0, 0, 5}))
			assert.False(t, inPool)
		})
		t.Run("ipv6_inverse", func(t *testing.T) {
			ip, err := net.ResolveIPAddr("ip", "fcdd:c5b4:ff5f:f4f0::5")
			assert.Nil(t, err)
			inPool := fakeMulti.IsIPInIPPool(net.IPAddress(ip.IP))
			assert.False(t, inPool)
		})
	})

	t.Run("allocateTwoAddressForTwoPool", func(t *testing.T) {
		address := fakeMulti.GetFakeIPForDomain("fakednstest.example.com")
		assert.Len(t, address, 2, "should be 2 address one for each pool")
		t.Run("eachOfThemShouldResolve:0", func(t *testing.T) {
			domain := fakeMulti.GetDomainFromFakeDNS(address[0])
			assert.Equal(t, "fakednstest.example.com", domain)
		})
		t.Run("eachOfThemShouldResolve:1", func(t *testing.T) {
			domain := fakeMulti.GetDomainFromFakeDNS(address[1])
			assert.Equal(t, "fakednstest.example.com", domain)
		})
	})

	t.Run("understandIPTypeSelector", func(t *testing.T) {
		t.Run("ipv4", func(t *testing.T) {
			address := fakeMulti.GetFakeIPForDomain3("fakednstestipv4.example.com", true, false)
			assert.Len(t, address, 1, "should be 1 address")
			assert.True(t, address[0].Family().IsIPv4())
		})
		t.Run("ipv6", func(t *testing.T) {
			address := fakeMulti.GetFakeIPForDomain3("fakednstestipv6.example.com", false, true)
			assert.Len(t, address, 1, "should be 1 address")
			assert.True(t, address[0].Family().IsIPv6())
		})
		t.Run("ipv46", func(t *testing.T) {
			address := fakeMulti.GetFakeIPForDomain3("fakednstestipv46.example.com", true, true)
			assert.Len(t, address, 2, "should be 2 address")
			assert.True(t, address[0].Family().IsIPv4())
			assert.True(t, address[1].Family().IsIPv6())
		})
	})
}

func TestFakeDNSInvalidPool(t *testing.T) {
	for name, cfg := range map[string]*FakeDnsPool{
		"bad prefix":  {IpPool: "192.0.2.0/40", LruSize: 1},
		"negative":    {IpPool: "192.0.2.0/24", LruSize: -1},
		"zero":        {IpPool: "192.0.2.0/24"},
		"full":        {IpPool: "192.0.2.0/30", LruSize: 4},
		"single IPv4": {IpPool: "192.0.2.1/32", LruSize: 1},
		"single IPv6": {IpPool: "2001:db8::/128", LruSize: 1},
	} {
		t.Run(name, func(t *testing.T) {
			h, err := NewFakeDNSHolderConfigOnly(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := h.Start(); err == nil {
				t.Fatal("invalid pool started")
			}
			if h.IsIPInIPPool(net.LocalHostIP) || h.GetDomainFromFakeDNS(nil) != "" || len(h.GetFakeIPForDomain("test")) != 0 {
				t.Fatal("failed start left a usable pool")
			}
		})
	}
}

func TestFakeDNSPoolWrap(t *testing.T) {
	for _, cidr := range []string{"0.0.0.1/30", "::/126", "255.255.255.252/30", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:fffc/126"} {
		t.Run(cidr, func(t *testing.T) {
			h, err := NewFakeDNSHolderConfigOnly(&FakeDnsPool{IpPool: cidr, LruSize: 3})
			if err != nil {
				t.Fatal(err)
			}
			if err := h.Start(); err != nil {
				t.Fatal(err)
			}
			_, pool, err := net.ParseCIDR(cidr)
			if err != nil {
				t.Fatal(err)
			}
			for i := range 32 {
				domain := strconv.Itoa(i) + ".test"
				got := h.GetFakeIPForDomain(domain)
				if len(got) != 1 || got[0] == nil || !pool.Contains(got[0].IP()) || len(got[0].IP()) != len(pool.IP) {
					t.Fatalf("invalid allocation %v", got)
				}
				if h.GetDomainFromFakeDNS(got[0]) != domain {
					t.Fatalf("failed reverse lookup for %v", got)
				}
			}
		})
	}
}

func TestFakeDNSMissingPools(t *testing.T) {
	for name, cfg := range map[string]*FakeDnsPoolMulti{
		"nil config": nil,
		"empty":      {},
		"nil pool":   {Pools: []*FakeDnsPool{nil}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := NewFakeDNSHolderMulti(cfg); err == nil {
				t.Fatal("missing pool accepted")
			}
		})
	}
}

func TestFakeDNSStats(t *testing.T) {
	multi, err := NewFakeDNSHolderMulti(&FakeDnsPoolMulti{Pools: []*FakeDnsPool{{IpPool: "::/126", LruSize: 2}}})
	if err != nil {
		t.Fatal(err)
	}
	for _, i := range []int{-1, 1} {
		if _, ok := multi.PoolStats(i); ok {
			t.Fatalf("pool index %d exists", i)
		}
	}
	if got, ok := multi.PoolStats(0); !ok || got != (PoolStats{}) {
		t.Fatalf("before start: %+v, %v", got, ok)
	}
	if err := multi.Start(); err != nil {
		t.Fatal(err)
	}
	first := multi.GetFakeIPForDomain("one.test")[0]
	multi.GetFakeIPForDomain("one.test")
	before, _ := multi.PoolStats(0)
	multi.GetFakeIPForDomain("two.test")
	multi.GetFakeIPForDomain("three.test")
	if multi.GetDomainFromFakeDNS(first) != "" {
		t.Fatal("oldest address was not evicted")
	}
	after, _ := multi.PoolStats(0)
	if before != (PoolStats{Entries: 1, Capacity: 2, IPv6: true}) || after != (PoolStats{Entries: 2, Capacity: 2, IPv6: true}) {
		t.Fatalf("unexpected snapshots: %+v, %+v", before, after)
	}
}

func TestFakeDNSConcurrentStartAndLookup(t *testing.T) {
	h, err := NewFakeDNSHolderConfigOnly(&FakeDnsPool{IpPool: "192.0.2.0/29", LruSize: 3})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Start(); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 32 {
			if err := h.Start(); err != nil {
				t.Error(err)
				return
			}
		}
	})
	for i := range 4 {
		wg.Go(func() {
			for j := range 64 {
				domain := strconv.Itoa(i*64+j) + ".test"
				ips := h.GetFakeIPForDomain3(domain, true, false)
				if len(ips) != 1 || !h.IsIPInIPPool(ips[0]) {
					t.Errorf("invalid allocation %v", ips)
					return
				}
				// The allocation may have been evicted or replaced already.
				h.GetDomainFromFakeDNS(ips[0])
				if got := h.Stats(); got.Capacity != 3 || got.Entries > got.Capacity || got.IPv6 {
					t.Errorf("invalid statistics %+v", got)
					return
				}
			}
		})
	}
	wg.Wait()
}
