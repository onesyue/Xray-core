package dns

// IPOptionSummary describes the requested families and FakeDNS flag, independent
// of which address families the resolver actually supports.
type IPOptionSummary struct {
	Families    string // "none", "ipv4", "ipv6", or "dual-stack"
	FakeEnabled bool
}

// SummarizeIPOption reports the query options without performing a lookup.
func SummarizeIPOption(option IPOption) IPOptionSummary {
	families := "none"
	switch {
	case option.IPv4Enable && option.IPv6Enable:
		families = "dual-stack"
	case option.IPv4Enable:
		families = "ipv4"
	case option.IPv6Enable:
		families = "ipv6"
	}
	return IPOptionSummary{Families: families, FakeEnabled: option.FakeEnable}
}
