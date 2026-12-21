package router

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"strings"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/features/routing/dns"
	"google.golang.org/protobuf/proto"
)

type Condition interface {
	Apply(ctx routing.Context) bool
}

// ConditionSnapshot describes one evaluation. Evaluated counts top-level
// matchers called before short-circuiting. Missing marks a nil condition.
type ConditionSnapshot struct {
	Total, Evaluated int
	Matched, Missing bool
}

// EvaluateCondition evaluates cond once, returning only counts and the result.
// Each call owns its snapshot. As with Apply, finish building the chain before
// sharing it and use a separate routing context for each concurrent request.
func EvaluateCondition(cond Condition, ctx routing.Context) (s ConditionSnapshot) {
	chain, ok := cond.(*ConditionChan)
	if !ok {
		chain = &ConditionChan{cond}
	}
	s.Matched = chain.apply(ctx, &s)
	return s
}

// A typed nil inside a matcher interface is not equal to nil.
func isNilMatcher(m any) bool {
	v := reflect.ValueOf(m)
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Pointer, reflect.Func, reflect.Map, reflect.Slice, reflect.Chan:
		return v.IsNil()
	default:
		return false
	}
}

type ConditionChan []Condition

func NewConditionChan() *ConditionChan {
	var condChan ConditionChan = make([]Condition, 0, 8)
	return &condChan
}

func (v *ConditionChan) Add(cond Condition) *ConditionChan {
	*v = append(*v, cond)
	return v
}

// Apply applies all conditions registered in this chan.
func (v *ConditionChan) Apply(ctx routing.Context) bool {
	return v.apply(ctx, nil)
}

func (v *ConditionChan) apply(ctx routing.Context, snapshot *ConditionSnapshot) bool {
	if snapshot != nil {
		snapshot.Total = v.Len()
		snapshot.Missing = v == nil
	}
	if v == nil {
		return false
	}
	for i, cond := range *v {
		if isNilMatcher(cond) {
			if snapshot != nil {
				snapshot.Missing = true
			}
			return false
		}
		if snapshot != nil {
			snapshot.Evaluated = i + 1
		}
		if !cond.Apply(ctx) {
			return false
		}
	}
	return true
}

func (v *ConditionChan) Len() int {
	if v == nil {
		return 0
	}
	return len(*v)
}

// The geodata registries retain the rules for reload. Keep them independent
// of the caller's slice, nested messages and CIDR bytes after compilation.
func cloneMatcherRules[T proto.Message](rules []T) []T {
	owned := make([]T, len(rules))
	for i, rule := range rules {
		owned[i] = proto.CloneOf(rule)
	}
	return owned
}

type DomainMatcher struct{ geodata.DomainMatcher }

func NewDomainMatcher(rules []*geodata.DomainRule) (*DomainMatcher, error) {
	for i, rule := range rules {
		switch v := rule.GetValue().(type) {
		case *geodata.DomainRule_Custom:
			if v == nil || strings.TrimSpace(v.Custom.GetValue()) == "" {
				return nil, errors.New("empty domain pattern at index ", i)
			}
		case *geodata.DomainRule_Geosite:
			if v == nil || strings.TrimSpace(v.Geosite.GetFile()) == "" || strings.TrimSpace(v.Geosite.GetCode()) == "" {
				return nil, errors.New("invalid geosite rule at index ", i)
			}
		default:
			return nil, errors.New("missing domain rule at index ", i)
		}
	}
	m, err := geodata.DomainReg.BuildDomainMatcher(cloneMatcherRules(rules))
	if err != nil {
		return nil, err
	}
	return &DomainMatcher{DomainMatcher: m}, nil
}

func (m *DomainMatcher) ApplyDomain(domain string) bool {
	return domain != "" && m != nil && !isNilMatcher(m.DomainMatcher) && m.MatchAny(strings.ToLower(domain))
}

// Apply implements Condition.
func (m *DomainMatcher) Apply(ctx routing.Context) bool {
	if m == nil || ctx == nil {
		return false
	}
	return m.ApplyDomain(ctx.GetTargetDomain())
}

type MatcherAsType byte

const (
	MatcherAsType_Local MatcherAsType = iota
	MatcherAsType_Source
	MatcherAsType_Target
	MatcherAsType_VlessRoute // for port
)

type IPMatcher struct {
	matcher geodata.IPMatcher
	asType  MatcherAsType
}

func NewIPMatcher(rules []*geodata.IPRule, asType MatcherAsType) (*IPMatcher, error) {
	if asType > MatcherAsType_Target {
		return nil, errors.New("invalid IP matcher type")
	}
	for i, rule := range rules {
		switch v := rule.GetValue().(type) {
		case *geodata.IPRule_Custom:
			if v == nil || v.Custom.GetCidr() == nil {
				return nil, errors.New("missing CIDR at index ", i)
			}
			cidr := v.Custom.Cidr
			if n := len(cidr.Ip); (n != 4 && n != 16) || cidr.Prefix > uint32(n*8) {
				return nil, errors.New("invalid CIDR at index ", i)
			}
		case *geodata.IPRule_Geoip:
			if v == nil || strings.TrimSpace(v.Geoip.GetFile()) == "" || strings.TrimSpace(v.Geoip.GetCode()) == "" {
				return nil, errors.New("invalid geoip rule at index ", i)
			}
		default:
			return nil, errors.New("missing IP rule at index ", i)
		}
	}
	m, err := geodata.IPReg.BuildIPMatcher(cloneMatcherRules(rules))
	if err != nil {
		return nil, err
	}
	return &IPMatcher{matcher: m, asType: asType}, nil
}

// Apply implements Condition.
func (m *IPMatcher) Apply(ctx routing.Context) bool {
	if m == nil || isNilMatcher(m.matcher) || ctx == nil {
		return false
	}
	var ips []net.IP

	switch m.asType {
	case MatcherAsType_Local:
		ips = ctx.GetLocalIPs()
	case MatcherAsType_Source:
		ips = ctx.GetSourceIPs()
	case MatcherAsType_Target:
		ips = ctx.GetTargetIPs()
	default:
		return false
	}

	return m.matcher.AnyMatch(ips)
}

type PortMatcher struct {
	port   net.MemoryPortList
	asType MatcherAsType
}

// NewPortMatcher returns nil for empty or malformed lists and unknown selectors.
// A nil matcher never matches.
func NewPortMatcher(list *net.PortList, asType MatcherAsType) *PortMatcher {
	if len(list.GetRange()) == 0 || asType > MatcherAsType_VlessRoute {
		return nil
	}
	for _, interval := range list.Range {
		if interval == nil || interval.From > interval.To || interval.To > math.MaxUint16 {
			return nil
		}
	}
	return &PortMatcher{
		port:   net.PortListFromProto(list),
		asType: asType,
	}
}

// Apply implements Condition.
func (v *PortMatcher) Apply(ctx routing.Context) bool {
	if v == nil || ctx == nil {
		return false
	}
	switch v.asType {
	case MatcherAsType_Local:
		return v.port.Contains(ctx.GetLocalPort())
	case MatcherAsType_Source:
		return v.port.Contains(ctx.GetSourcePort())
	case MatcherAsType_Target:
		return v.port.Contains(ctx.GetTargetPort())
	case MatcherAsType_VlessRoute:
		return v.port.Contains(ctx.GetVlessRoute())
	default:
		return false
	}
}

type NetworkMatcher struct {
	list [8]bool
}

func NewNetworkMatcher(network []net.Network) NetworkMatcher {
	var matcher NetworkMatcher
	for _, n := range network {
		if n >= 0 && int(n) < len(matcher.list) {
			matcher.list[n] = true
		}
	}
	return matcher
}

// Apply implements Condition.
func (v NetworkMatcher) Apply(ctx routing.Context) bool {
	if ctx == nil {
		return false
	}
	n := ctx.GetNetwork()
	return n >= 0 && int(n) < len(v.list) && v.list[n]
}

type UserMatcher struct {
	user    []string
	pattern []*regexp.Regexp
}

func NewUserMatcher(users []string) *UserMatcher {
	usersCopy := make([]string, 0, len(users))
	patternsCopy := make([]*regexp.Regexp, 0, len(users))
	for _, user := range users {
		if len(user) > 0 {
			if len(user) > 7 && strings.HasPrefix(user, "regexp:") {
				if re, err := regexp.Compile(user[7:]); err == nil {
					patternsCopy = append(patternsCopy, re)
				}
				// Items of users slice with an invalid regexp syntax are ignored.
				continue
			}
			usersCopy = append(usersCopy, user)
		}
	}
	return &UserMatcher{
		user:    usersCopy,
		pattern: patternsCopy,
	}
}

// Apply implements Condition.
func (v *UserMatcher) Apply(ctx routing.Context) bool {
	if v == nil || ctx == nil {
		return false
	}
	user := ctx.GetUser()
	if len(user) == 0 {
		return false
	}
	for _, u := range v.user {
		if u == user {
			return true
		}
	}
	for _, re := range v.pattern {
		if re.MatchString(user) {
			return true
		}
	}
	return false
}

type InboundTagMatcher struct {
	tags []string
}

func NewInboundTagMatcher(tags []string) *InboundTagMatcher {
	tagsCopy := make([]string, 0, len(tags))
	for _, tag := range tags {
		if len(tag) > 0 {
			tagsCopy = append(tagsCopy, tag)
		}
	}
	return &InboundTagMatcher{
		tags: tagsCopy,
	}
}

// Apply implements Condition.
func (v *InboundTagMatcher) Apply(ctx routing.Context) bool {
	if v == nil || ctx == nil {
		return false
	}
	tag := ctx.GetInboundTag()
	if len(tag) == 0 {
		return false
	}
	for _, t := range v.tags {
		if t == tag {
			return true
		}
	}
	return false
}

type ProtocolMatcher struct {
	protocols []string
}

func NewProtocolMatcher(protocols []string) *ProtocolMatcher {
	pCopy := make([]string, 0, len(protocols))

	for _, p := range protocols {
		if len(p) > 0 {
			pCopy = append(pCopy, p)
		}
	}

	return &ProtocolMatcher{
		protocols: pCopy,
	}
}

// Apply implements Condition.
func (m *ProtocolMatcher) Apply(ctx routing.Context) bool {
	if m == nil || ctx == nil {
		return false
	}
	protocol := ctx.GetProtocol()
	if len(protocol) == 0 {
		return false
	}
	for _, p := range m.protocols {
		if strings.HasPrefix(protocol, p) {
			return true
		}
	}
	return false
}

type AttributeMatcher struct {
	configuredKeys map[string]*regexp.Regexp
}

// Match implements attributes matching.
func (m *AttributeMatcher) Match(attrs map[string]string) bool {
	if m == nil {
		return false
	}
	// header keys are case insensitive most likely. So we do a convert
	httpHeaders := make(map[string]string)
	for key, value := range attrs {
		httpHeaders[strings.ToLower(key)] = value
	}
	for key, regex := range m.configuredKeys {
		if a, ok := httpHeaders[key]; !ok || regex == nil || !regex.MatchString(a) {
			return false
		}
	}
	return true
}

// Apply implements Condition.
func (m *AttributeMatcher) Apply(ctx routing.Context) bool {
	if m == nil || ctx == nil {
		return false
	}
	attributes := ctx.GetAttributes()
	if attributes == nil {
		return false
	}
	return m.Match(attributes)
}

type ProcessNameMatcher struct {
	ProcessNames  []string
	AbsPaths      []string
	Folders       []string
	MatchXraySelf bool
}

func NewProcessNameMatcher(names []string) *ProcessNameMatcher {
	processNames := []string{}
	folders := []string{}
	absPaths := []string{}
	matchXraySelf := false
	for _, name := range names {
		if name == "self/" {
			matchXraySelf = true
			continue
		}
		// replace xray/ with self executable path
		if name == "xray/" {
			xrayPath, err := os.Executable()
			if err != nil {
				errors.LogError(context.Background(), "Failed to get xray executable path: ", err)
				continue
			}
			name = xrayPath
		}
		name := filepath.ToSlash(name)
		// /usr/bin/
		if strings.HasSuffix(name, "/") {
			folders = append(folders, name)
			continue
		}
		// /usr/bin/curl
		if strings.Contains(name, "/") {
			absPaths = append(absPaths, name)
			continue
		}
		// curl.exe or curl
		processNames = append(processNames, strings.TrimSuffix(name, ".exe"))
	}
	return &ProcessNameMatcher{
		ProcessNames:  processNames,
		AbsPaths:      absPaths,
		Folders:       folders,
		MatchXraySelf: matchXraySelf,
	}
}

func (m *ProcessNameMatcher) Apply(ctx routing.Context) bool {
	if m == nil || ctx == nil || len(ctx.GetSourceIPs()) == 0 {
		return false
	}

	srcPort := uint16(ctx.GetSourcePort())
	srcIP := ctx.GetSourceIPs()[0].String()

	var network string
	switch ctx.GetNetwork() {
	case net.Network_TCP:
		network = "tcp"
	case net.Network_UDP:
		network = "udp"
	default:
		return false
	}

	var dstIP string
	var dstPort uint16 = 0

	// do not use resolved IP because Android process lookup needs original dst ip
	resolvableContext, ok := ctx.(*dns.ResolvableContext)
	if ok && len(resolvableContext.Context.GetTargetIPs()) > 0 {
		dstIP = resolvableContext.Context.GetTargetIPs()[0].String()
		dstPort = uint16(resolvableContext.Context.GetTargetPort())
	} else if len(ctx.GetTargetIPs()) > 0 {
		dstIP = ctx.GetTargetIPs()[0].String()
		dstPort = uint16(ctx.GetTargetPort())
	}

	pid, name, absPath, err := net.FindProcess(network, srcIP, uint16(srcPort), dstIP, uint16(dstPort))
	if err != nil {
		if err != net.ErrNotLocal {
			errors.LogError(context.Background(), "Unables to find local process name: ", err)
		}
		return false
	}
	if m.MatchXraySelf {
		if pid == os.Getpid() {
			return true
		}
	}
	if slices.Contains(m.ProcessNames, name) {
		return true
	}
	if slices.Contains(m.AbsPaths, absPath) {
		return true
	}
	for _, f := range m.Folders {
		if strings.HasPrefix(absPath, f) {
			return true
		}
	}
	return false
}

// LocalOSMatcher matches the operating system Xray itself is running on. That never
// changes while Xray is running, so the result is resolved when the rule is built.
type LocalOSMatcher struct {
	matched bool
}

func NewLocalOSMatcher(names []string) *LocalOSMatcher {
	return &LocalOSMatcher{
		matched: slices.ContainsFunc(names, func(name string) bool {
			return strings.EqualFold(name, runtime.GOOS)
		}),
	}
}

// Apply implements Condition.
func (m *LocalOSMatcher) Apply(_ routing.Context) bool {
	return m != nil && m.matched
}
