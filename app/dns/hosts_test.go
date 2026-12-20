package dns_test

import (
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"
	. "github.com/xtls/xray-core/app/dns"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/dns"
)

func fullHostRule(name string) *geodata.DomainRule {
	return &geodata.DomainRule{Value: &geodata.DomainRule_Custom{
		Custom: &geodata.Domain{Type: geodata.Domain_Full, Value: name},
	}}
}

func TestStaticHostsIncompleteMappings(t *testing.T) {
	hosts, err := NewStaticHosts([]*Config_HostMapping{
		nil, {}, {Domain: &geodata.DomainRule{}},
		{Domain: &geodata.DomainRule{Value: (*geodata.DomainRule_Custom)(nil)}},
		{Domain: &geodata.DomainRule{Value: &geodata.DomainRule_Custom{}}},
		{Domain: &geodata.DomainRule{Value: &geodata.DomainRule_Geosite{}}},
		{Domain: fullHostRule(" ")},
		{Domain: fullHostRule("empty.test")},
		{Domain: fullHostRule("invalid.test"), Ip: [][]byte{nil, {}, {1, 2, 3}}},
		{Domain: fullHostRule("mixed.test"), Ip: [][]byte{{1}, {192, 0, 2, 1}, {2}}},
		{Domain: fullHostRule("alias.test"), ProxiedDomain: "mixed.test"},
		{Domain: fullHostRule("blocked.test"), ProxiedDomain: "#0"},
	})
	if err != nil {
		t.Fatal(err)
	}
	d := new(Diagnostics)
	hosts.SetDiagnostics(d)
	v4 := dns.IPOption{IPv4Enable: true}
	for _, name := range []string{"", "unknown.test"} {
		if ips, err := hosts.Lookup(name, v4); err != nil || ips != nil {
			t.Fatal("unknown host did not return a miss")
		}
	}
	for _, name := range []string{"empty.test", "invalid.test"} {
		if ips, err := hosts.Lookup(name, v4); err != nil || ips == nil || len(ips) != 0 {
			t.Fatal("empty mapping must not fall through to upstream")
		}
	}
	if ips, err := hosts.Lookup("alias.test", v4); err != nil || len(ips) != 1 || !ips[0].IP().Equal(net.IP{192, 0, 2, 1}) {
		t.Fatal("valid address lost or mapped to the wrong rule")
	}
	if _, err := hosts.Lookup("blocked.test", v4); err != dns.ErrEmptyResponse {
		t.Fatal("response code zero no longer blocks the lookup")
	}
	if got := d.Snapshot(); got != (DiagnosticSnapshot{HostsMatches: 4}) {
		t.Fatalf("expected one match per top-level lookup, got %+v", got)
	}
}

func TestStaticHostsMalformedTargets(t *testing.T) {
	for _, target := range []string{"#", "#-1", "#65536", "#bad", " "} {
		if _, err := NewStaticHosts([]*Config_HostMapping{{Domain: fullHostRule("rcode.test"), ProxiedDomain: target}}); err == nil {
			t.Fatal("invalid host target accepted")
		}
	}
}

func TestStaticHostsConcurrentDiagnostics(t *testing.T) {
	hosts, err := NewStaticHosts([]*Config_HostMapping{{Domain: fullHostRule("match.test"), ProxiedDomain: "#3"}})
	if err != nil {
		t.Fatal(err)
	}
	var first, second Diagnostics
	hosts.SetDiagnostics(&first)
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 100 {
			hosts.SetDiagnostics(&second)
			_ = first.Snapshot()
			hosts.SetDiagnostics(&first)
		}
	})
	for range 4 {
		wg.Go(func() {
			for range 100 {
				if _, err := hosts.Lookup("match.test", dns.IPOption{}); dns.RCodeFromError(err) != 3 {
					t.Error("unexpected response code")
					return
				}
			}
		})
	}
	wg.Wait()
	if first.Snapshot().HostsMatches+second.Snapshot().HostsMatches != 400 {
		t.Fatal("match lost or double counted during diagnostics switch")
	}
}

func TestStaticHosts(t *testing.T) {
	pb := []*Config_HostMapping{
		{
			Domain:        &geodata.DomainRule{Value: &geodata.DomainRule_Custom{Custom: &geodata.Domain{Type: geodata.Domain_Domain, Value: "lan"}}},
			ProxiedDomain: "#3",
		},
		{
			Domain: &geodata.DomainRule{Value: &geodata.DomainRule_Custom{Custom: &geodata.Domain{Type: geodata.Domain_Full, Value: "example.com"}}},
			Ip: [][]byte{
				{1, 1, 1, 1},
			},
		},
		{
			Domain: &geodata.DomainRule{Value: &geodata.DomainRule_Custom{Custom: &geodata.Domain{Type: geodata.Domain_Full, Value: "proxy.xray.com"}}},
			Ip: [][]byte{
				{1, 2, 3, 4},
				{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1},
			},
			ProxiedDomain: "another-proxy.xray.com",
		},
		{
			Domain:        &geodata.DomainRule{Value: &geodata.DomainRule_Custom{Custom: &geodata.Domain{Type: geodata.Domain_Full, Value: "proxy2.xray.com"}}},
			ProxiedDomain: "proxy.xray.com",
		},
		{
			Domain: &geodata.DomainRule{Value: &geodata.DomainRule_Custom{Custom: &geodata.Domain{Type: geodata.Domain_Domain, Value: "example.cn"}}},
			Ip: [][]byte{
				{2, 2, 2, 2},
			},
		},
		{
			Domain: &geodata.DomainRule{Value: &geodata.DomainRule_Custom{Custom: &geodata.Domain{Type: geodata.Domain_Domain, Value: "baidu.com"}}},
			Ip: [][]byte{
				{127, 0, 0, 1},
				{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1},
			},
		},
	}

	hosts, err := NewStaticHosts(pb)
	common.Must(err)

	{
		_, err := hosts.Lookup("example.com.lan", dns.IPOption{})
		if dns.RCodeFromError(err) != 3 {
			t.Error(err)
		}
	}

	{
		ips, _ := hosts.Lookup("example.com", dns.IPOption{
			IPv4Enable: true,
			IPv6Enable: true,
		})
		if len(ips) != 1 {
			t.Error("expect 1 IP, but got ", len(ips))
		}
		if diff := cmp.Diff([]byte(ips[0].IP()), []byte{1, 1, 1, 1}); diff != "" {
			t.Error(diff)
		}
	}

	{
		domain, _ := hosts.Lookup("proxy.xray.com", dns.IPOption{
			IPv4Enable: true,
			IPv6Enable: false,
		})
		if len(domain) != 1 {
			t.Error("expect 1 domain, but got ", len(domain))
		}
		if diff := cmp.Diff(domain[0].Domain(), "another-proxy.xray.com"); diff != "" {
			t.Error(diff)
		}
	}

	{
		domain, _ := hosts.Lookup("proxy2.xray.com", dns.IPOption{
			IPv4Enable: true,
			IPv6Enable: false,
		})
		if len(domain) != 1 {
			t.Error("expect 1 domain, but got ", len(domain))
		}
		if diff := cmp.Diff(domain[0].Domain(), "another-proxy.xray.com"); diff != "" {
			t.Error(diff)
		}
	}

	{
		ips, _ := hosts.Lookup("www.example.cn", dns.IPOption{
			IPv4Enable: true,
			IPv6Enable: true,
		})
		if len(ips) != 1 {
			t.Error("expect 1 IP, but got ", len(ips))
		}
		if diff := cmp.Diff([]byte(ips[0].IP()), []byte{2, 2, 2, 2}); diff != "" {
			t.Error(diff)
		}
	}

	{
		ips, _ := hosts.Lookup("baidu.com", dns.IPOption{
			IPv4Enable: false,
			IPv6Enable: true,
		})
		if len(ips) != 1 {
			t.Error("expect 1 IP, but got ", len(ips))
		}
		if diff := cmp.Diff([]byte(ips[0].IP()), []byte(net.LocalHostIPv6.IP())); diff != "" {
			t.Error(diff)
		}
	}
}
