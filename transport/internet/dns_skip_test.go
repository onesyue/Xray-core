package internet_test

import (
	"net/netip"
	"slices"
	"strings"
	"testing"

	"github.com/xtls/xray-core/transport/internet"
)

func TestSkipDNSServers(t *testing.T) {
	internet.SkipDNSServers([]netip.Addr{netip.MustParseAddr("::ffff:203.0.113.53"), netip.MustParseAddr("2001:db8::53")})
	t.Cleanup(func() { internet.SkipDNSServers(nil) })
	for address, want := range map[string]bool{
		"203.0.113.53:53":   true,
		"[2001:db8::53]:53": true,
		"198.51.100.53:53":  false,
		"localhost:53":      false,
	} {
		if got := internet.IsSkippedDNSServer(address); got != want {
			t.Errorf("IsSkippedDNSServer(%q) = %v, want %v", address, got, want)
		}
	}
	internet.SkipDNSServers(nil)
	if internet.IsSkippedDNSServer("203.0.113.53:53") {
		t.Error("still skipped after SkipDNSServers(nil)")
	}
}

func TestDnsSkipDiag(t *testing.T) {
	servers := []netip.Addr{{}, netip.MustParseAddr("192.0.2.53")}
	internet.SkipDNSServers(servers)
	t.Cleanup(func() { internet.SkipDNSServers(nil) })
	servers[1] = netip.Addr{}
	if got := internet.DiagnoseDNSSkip("192.0.2.53:53", nil); !got.Skipped || got.MatchedRule != -1 {
		t.Fatal("当前跳过列表的命中不应计入空预览规则")
	}

	rules := []string{"192.0.2.0/33", "192.0.2.0/24", "192.0.2.53", "2001:db8::/32", "Example.Org.", "-bad.example"}
	before := slices.Clone(rules)
	for _, tc := range []struct {
		name           string
		address        string
		valid, skipped bool
		match          int
	}{
		{"首条有效匹配", "192.0.2.53:53", true, true, 1},
		{"映射地址", "[::ffff:192.0.2.53]:5353", true, true, 1},
		{"仅预览匹配", "192.0.2.1:53", true, false, 1},
		{"IPv6 网段", "[2001:db8::1]:53", true, false, 3},
		{"网段外", "[2001:db9::1]:53", true, false, -1},
		{"完整域名", "example.org:53", true, false, 4},
		{"子域名", "Dns.EXAMPLE.org.:53", true, false, 4},
		{"相似后缀", "notexample.org:53", true, false, -1},
		{"空目标", "", false, false, -1},
		{"端口缺失", "192.0.2.53", false, false, -1},
		{"端口溢出", "example.org:65536", false, false, -1},
		{"非法域名", "bad..example.org:53", false, false, -1},
		{"非法地址", "999.0.0.1:53", false, false, -1},
		{"用户信息", "user@dns.example.org:53", false, false, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := internet.DiagnoseDNSSkip(tc.address, rules)
			want := internet.DNSSkipDiagnostic{ValidTarget: tc.valid, Skipped: tc.skipped, MatchedRule: tc.match, InvalidRules: 2}
			if got != want {
				t.Fatalf("诊断结果为 %+v，期望 %+v", got, want)
			}
		})
	}
	if !slices.Equal(before, rules) || !internet.IsSkippedDNSServer("192.0.2.53:53") || internet.IsSkippedDNSServer("192.0.2.1:53") {
		t.Fatal("预览改变了规则或当前跳过列表")
	}
}

func TestDnsSkipDiagRules(t *testing.T) {
	invalid := []string{
		"", ".", ".example.org", "example.org..", "*.example.org", "a..b", "a-.b", "-a.b", "a_b", "a b", "a:53",
		strings.Repeat("a", 64) + ".org", strings.Repeat("abc.", 63) + "org",
		"192.0.2.999", "192.0.2.0/-1", "2001:db8::/129", "::/bad", "example.org/24", "192.0.2.53/",
	}
	if got := internet.DiagnoseDNSSkip("dns.example.org:53", invalid); got.InvalidRules != len(invalid) || got.MatchedRule != -1 {
		t.Fatalf("无效规则未全部排除，结果为 %+v", got)
	}
	for _, rule := range []string{"192.0.2.53", "::ffff:192.0.2.53", "::ffff:192.0.2.0/120", "0.0.0.0/0", "192.0.2.53/32"} {
		if got := internet.DiagnoseDNSSkip("192.0.2.53:53", []string{rule}); got.MatchedRule != 0 || got.InvalidRules != 0 {
			t.Fatalf("有效地址规则未命中，结果为 %+v", got)
		}
	}
	if got := internet.DiagnoseDNSSkip("example.org:53", nil); got.MatchedRule != -1 || got.InvalidRules != 0 {
		t.Fatal("空规则列表不应命中")
	}
}
