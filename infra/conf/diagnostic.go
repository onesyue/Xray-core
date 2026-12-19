package conf

import (
	"encoding/json"
	"fmt"
	"net/netip"
	"sort"
	"strings"
)

// DiagnosticCode is a stable, machine-readable category returned by LintJSON.
type DiagnosticCode string

const (
	InvalidConfig             DiagnosticCode = "invalid_config"
	DuplicateTag              DiagnosticCode = "duplicate_tag"
	DanglingOutbound          DiagnosticCode = "dangling_outbound"
	DanglingBalancer          DiagnosticCode = "dangling_balancer"
	InvalidPort               DiagnosticCode = "invalid_port"
	InvalidCIDR               DiagnosticCode = "invalid_cidr"
	TransportSecurityConflict DiagnosticCode = "transport_security_conflict"
)

// Diagnostic contains only a fixed code and a path made from schema field
// names and zero-based indices. Neither field contains configuration values.
type Diagnostic struct {
	Code DiagnosticCode `json:"code"`
	Path string         `json:"path"`
}

// Decode only structural fields. In particular, decoding Config directly
// would resolve environment references in addresses and port lists.
type lintDocument struct {
	Inbounds  []*lintEndpoint `json:"inbounds"`
	Outbounds []*lintEndpoint `json:"outbounds"`
	Routing   struct {
		Balancers []*BalancingRule `json:"balancers"`
		Rules     []*lintRule      `json:"rules"`
	} `json:"routing"`
	API     struct{ Tag string }      `json:"api"`
	Metrics MetricsConfig             `json:"metrics"`
	Reverse *struct{}                 `json:"reverse"`
	Geodata struct{ Outbound string } `json:"geodata"`
	FakeDNS *FakeDNSConfig            `json:"fakeDns"`
}

type lintEndpoint struct {
	Tag         string                           `json:"tag"`
	Protocol    string                           `json:"protocol"`
	Port        json.RawMessage                  `json:"port"`
	SendThrough string                           `json:"sendThrough"`
	Stream      *lintStream                      `json:"streamSettings"`
	Sniffing    struct{ IPsExcluded StringList } `json:"sniffing"`
	Settings    struct {
		Users      []lintUser      `json:"users"`
		Clients    []lintUser      `json:"clients"`
		Port       json.RawMessage `json:"port"`
		Servers    []*lintTarget   `json:"servers"`
		Vnext      []*lintTarget   `json:"vnext"`
		FinalRules []*struct {
			IP   StringList      `json:"ip"`
			Port json.RawMessage `json:"port"`
		} `json:"finalRules"`
	} `json:"settings"`
}

type lintUser struct {
	Reverse struct{ Tag string } `json:"reverse"`
}

type lintTarget struct {
	Port json.RawMessage `json:"port"`
}

type lintRule struct {
	RouterRule
	Port       json.RawMessage `json:"port"`
	SourcePort json.RawMessage `json:"sourcePort"`
	LocalPort  json.RawMessage `json:"localPort"`
	VlessRoute json.RawMessage `json:"vlessRoute"`
	IP         StringList      `json:"ip"`
	SourceIP   StringList      `json:"sourceIP"`
	Source     StringList      `json:"source"`
	LocalIP    StringList      `json:"localIP"`
}

type configLint struct {
	issues    []Diagnostic
	outbounds map[string]bool
	balancers map[string]bool
}

func (l *configLint) report(code DiagnosticCode, path string) {
	l.issues = append(l.issues, Diagnostic{Code: code, Path: path})
}

func (l *configLint) declare(tags map[string]bool, tag, path string) {
	if tag == "" {
		return
	}
	if tags[tag] {
		l.report(DuplicateTag, path)
	}
	tags[tag] = true
}

func (l *configLint) outbound(tag, path string) {
	if tag != "" && !l.outbounds[tag] {
		l.report(DanglingOutbound, path)
	}
}

// LintJSON inspects one strict JSON configuration without building it, reading
// files, resolving environment variables, or loading geodata. It checks local
// declarations before references, so forward references work. Diagnostics
// follow a fixed traversal order, independent of JSON object key order.
// An empty result does not guarantee the configuration will build.
func LintJSON(data []byte) []Diagnostic {
	var doc *lintDocument
	if err := json.Unmarshal(data, &doc); err != nil || doc == nil {
		return []Diagnostic{{Code: InvalidConfig, Path: "$"}}
	}
	l := configLint{outbounds: make(map[string]bool), balancers: make(map[string]bool)}
	inbounds := make(map[string]bool)
	for i, ep := range doc.Inbounds {
		if ep != nil {
			l.declare(inbounds, ep.Tag, fmt.Sprintf("$.inbounds[%d].tag", i))
			if strings.EqualFold(ep.Protocol, "vless") {
				users, field := ep.Settings.Users, "users"
				if ep.Settings.Clients != nil {
					users, field = ep.Settings.Clients, "clients"
				}
				for j, user := range users {
					if user.Reverse.Tag != "" {
						l.declare(l.outbounds, user.Reverse.Tag, fmt.Sprintf("$.inbounds[%d].settings.%s[%d].reverse.tag", i, field, j))
					}
				}
			}
		}
	}
	for i, ep := range doc.Outbounds {
		if ep != nil {
			l.declare(l.outbounds, ep.Tag, fmt.Sprintf("$.outbounds[%d].tag", i))
		}
	}
	l.declare(l.outbounds, doc.API.Tag, "$.api.tag")
	metrics := doc.Metrics.Tag
	if metrics == "" && doc.Metrics.Listen != "" {
		metrics = "Metrics"
	}
	l.declare(l.outbounds, metrics, "$.metrics.tag")
	if doc.Reverse != nil {
		l.report(InvalidConfig, "$.reverse")
	}
	for i, b := range doc.Routing.Balancers {
		if b != nil {
			l.declare(l.balancers, b.Tag, fmt.Sprintf("$.routing.balancers[%d].tag", i))
		}
	}

	for i, ep := range doc.Inbounds {
		l.endpoint(ep, fmt.Sprintf("$.inbounds[%d]", i), true)
	}
	for i, ep := range doc.Outbounds {
		l.endpoint(ep, fmt.Sprintf("$.outbounds[%d]", i), false)
	}
	l.outbound(doc.Geodata.Outbound, "$.geodata.outbound")
	l.checkBalancers(doc.Routing.Balancers)
	rules := make(map[string]bool)
	for i, r := range doc.Routing.Rules {
		path := fmt.Sprintf("$.routing.rules[%d]", i)
		if r == nil {
			l.report(InvalidConfig, path)
			continue
		}
		l.declare(rules, r.RuleTag, path+".ruleTag")
		l.outbound(r.OutboundTag, path+".outboundTag")
		if r.BalancerTag != "" && !l.balancers[r.BalancerTag] {
			l.report(DanglingBalancer, path+".balancerTag")
		}
		if r.OutboundTag == "" && r.BalancerTag == "" {
			l.report(InvalidConfig, path)
		}
		l.ports(r.Port, path+".port")
		l.ports(r.SourcePort, path+".sourcePort")
		l.ports(r.LocalPort, path+".localPort")
		l.ports(r.VlessRoute, path+".vlessRoute")
		l.ips(r.IP, path+".ip")
		if r.SourceIP != nil {
			l.ips(r.SourceIP, path+".sourceIP")
		} else {
			l.ips(r.Source, path+".source")
		}
		l.ips(r.LocalIP, path+".localIP")
	}
	if f := doc.FakeDNS; f != nil {
		if f.pool != nil {
			l.prefix(f.pool.IPPool, "$.fakeDns.ipPool")
		}
		for i, pool := range f.pools {
			path := fmt.Sprintf("$.fakeDns[%d]", i)
			if pool == nil {
				l.report(InvalidConfig, path)
			} else {
				l.prefix(pool.IPPool, path+".ipPool")
			}
		}
	}
	return l.issues
}

func (l *configLint) checkBalancers(balancers []*BalancingRule) {
	if len(balancers) == 0 {
		return
	}
	// Selectors are prefixes. The first tag >= the prefix is its first
	// possible match, without scanning all tags for every selector.
	tags := sortMapKeys(l.outbounds)
	for i, b := range balancers {
		path := fmt.Sprintf("$.routing.balancers[%d]", i)
		if b == nil {
			l.report(InvalidConfig, path)
			continue
		}
		for j, prefix := range b.Selectors {
			k := sort.SearchStrings(tags, prefix)
			if k == len(tags) || !strings.HasPrefix(tags[k], prefix) {
				l.report(DanglingOutbound, fmt.Sprintf("%s.selector[%d]", path, j))
			}
		}
		l.outbound(b.FallbackTag, path+".fallbackTag")
	}
}

type lintStream struct {
	Port     json.RawMessage `json:"port"`
	Method   *string         `json:"method"`
	Network  string          `json:"network"`
	Security string          `json:"security"`
	TLS      *struct {
		MinVersion string `json:"minVersion"`
		MaxVersion string `json:"maxVersion"`
	} `json:"tlsSettings"`
	Reality *struct{}                    `json:"realitySettings"`
	Sockopt struct{ DialerProxy string } `json:"sockopt"`
}

func (l *configLint) endpoint(ep *lintEndpoint, path string, inbound bool) {
	if ep == nil {
		l.report(InvalidConfig, path)
		return
	}
	if inbound {
		l.ports(ep.Port, path+".port")
		l.ips(ep.Sniffing.IPsExcluded, path+".sniffing.ipsExcluded")
	} else {
		if strings.Contains(ep.SendThrough, "/") {
			l.prefix(ep.SendThrough, path+".sendThrough")
		}
		// A zero DNS port leaves rewritePort in effect.
		if !strings.EqualFold(ep.Protocol, "dns") || string(ep.Settings.Port) != "0" {
			l.port(ep.Settings.Port, path+".settings.port")
		}
		l.targets(ep.Settings.Servers, path+".settings.servers")
		l.targets(ep.Settings.Vnext, path+".settings.vnext")
		for i, rule := range ep.Settings.FinalRules {
			p := fmt.Sprintf("%s.settings.finalRules[%d]", path, i)
			if rule == nil {
				l.report(InvalidConfig, p)
				continue
			}
			l.ips(rule.IP, p+".ip")
			l.ports(rule.Port, p+".port")
		}
	}
	if s := ep.Stream; s != nil {
		p := path + ".streamSettings"
		l.port(s.Port, p+".port")
		l.outbound(s.Sockopt.DialerProxy, p+".sockopt.dialerProxy")
		if s.conflicts(ep.Protocol) {
			l.report(TransportSecurityConflict, p)
		}
	}
}

func (l *configLint) targets(targets []*lintTarget, path string) {
	for i, target := range targets {
		p := fmt.Sprintf("%s[%d]", path, i)
		if target == nil {
			l.report(InvalidConfig, p)
		} else {
			l.port(target.Port, p+".port")
		}
	}
}

func (s *lintStream) conflicts(protocol string) bool {
	network := strings.ToLower(s.Network)
	if s.Method != nil {
		network = strings.ToLower(*s.Method)
	}
	if network == "masque" && !strings.EqualFold(protocol, "masque") ||
		network == "xdrive" && !strings.EqualFold(protocol, "vless") {
		return true
	}
	switch strings.ToLower(s.Security) {
	case "", "none":
		return s.TLS != nil || s.Reality != nil
	case "tls":
		if s.Reality != nil {
			return true
		}
		// TLS without explicit settings uses the builder's defaults.
		return s.TLS != nil && s.TLS.MinVersion != "" && s.TLS.MaxVersion != "" && s.TLS.MinVersion > s.TLS.MaxVersion
	case "reality":
		if s.Reality == nil || s.TLS != nil {
			return true
		}
		switch network {
		case "", "tcp", "raw", "xhttp", "splithttp", "grpc":
			return false
		default:
			return true
		}
	default:
		return true
	}
}

func (l *configLint) port(raw json.RawMessage, path string) {
	if len(raw) == 0 {
		return
	}
	if port, err := parseIntPort(raw); err != nil || port == 0 {
		l.report(InvalidPort, path)
	}
}

func (l *configLint) ports(raw json.RawMessage, path string) {
	if len(raw) == 0 || raw[0] != '"' {
		l.port(raw, path)
		return
	}
	var list string
	if json.Unmarshal(raw, &list) != nil {
		l.report(InvalidPort, path)
		return
	}
	for part := range strings.SplitSeq(list, ",") {
		part = strings.TrimSpace(part)
		if strings.HasPrefix(part, "env:") && len(part) > len("env:") {
			continue
		}
		from, to, err := parseLiteralPort(part)
		if err != nil || from == 0 || from > to {
			l.report(InvalidPort, path)
			return
		}
	}
}

func (l *configLint) prefix(value, path string) {
	if _, err := netip.ParsePrefix(value); err != nil {
		l.report(InvalidCIDR, path)
	}
}

func (l *configLint) ips(ips []string, path string) {
	for i, ip := range ips {
		// Named geodata rules may contain file paths. Never open those files.
		ip = strings.TrimPrefix(strings.TrimSpace(ip), "!")
		if strings.HasPrefix(ip, "geoip:") || strings.HasPrefix(ip, "ext:") || strings.HasPrefix(ip, "ext-ip:") {
			continue
		}
		if strings.Contains(ip, "/") {
			l.prefix(ip, fmt.Sprintf("%s[%d]", path, i))
		} else if _, err := netip.ParseAddr(ip); err != nil {
			l.report(InvalidCIDR, fmt.Sprintf("%s[%d]", path, i))
		}
	}
}
