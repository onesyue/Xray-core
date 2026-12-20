package fakedns

import (
	"net"
	"testing"
	"testing/synctest"
)

func TestPoolAddressWidth(t *testing.T) {
	for _, tc := range []struct {
		name  string
		width int
		base  byte
	}{
		{"short IPv4", net.IPv4len, 0},
		{"short IPv6", net.IPv6len, 0},
		{"IPv4 wrap", net.IPv4len, 255},
		{"IPv6 wrap", net.IPv6len, 255},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ip := make(net.IP, tc.width)
				for i := range ip {
					ip[i] = tc.base
				}
				pool := net.IPNet{IP: ip, Mask: net.CIDRMask(tc.width*8-2, tc.width*8)}
				h := Holder{config: &FakeDnsPool{IpPool: pool.String(), LruSize: 3}}
				if h.Start() != nil {
					t.Fatal("valid pool rejected")
				}
				defer h.Close()
				for _, name := range []string{"a.test", "b.test", "c.test", "d.test", "e.test"} {
					addrs := h.GetFakeIPForDomain(name)
					if len(addrs) != 1 || len(addrs[0].IP()) != tc.width || !h.IsIPInIPPool(addrs[0]) || h.GetDomainFromFakeDNS(addrs[0]) != name {
						t.Fatal("pool lost address width or reverse mapping")
					}
				}
				for _, name := range []string{"c.test", "d.test", "e.test"} {
					if _, ok := h.domainToIP.Get(name); !ok {
						t.Fatal("unexpected eviction")
					}
				}
			})
		})
	}
}

func TestPoolRejectsInvalidCapacity(t *testing.T) {
	pool := net.IPNet{IP: make(net.IP, net.IPv4len), Mask: net.CIDRMask(30, 32)}
	for _, n := range []int64{-1, 0, 4, 5, 1<<32 + 1} {
		h := Holder{config: &FakeDnsPool{IpPool: pool.String(), LruSize: n}}
		if h.Start() == nil {
			t.Fatal("invalid pool capacity accepted")
		}
	}
}
