package conf

import (
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strings"

	"github.com/xtls/xray-core/app/router"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"

	"google.golang.org/protobuf/proto"
)

// StrategyConfig represents a strategy config
type StrategyConfig struct {
	Type     string           `json:"type"`
	Settings *json.RawMessage `json:"settings"`
}

type BalancingRule struct {
	Tag         string         `json:"tag"`
	Selectors   StringList     `json:"selector"`
	Strategy    StrategyConfig `json:"strategy"`
	FallbackTag string         `json:"fallbackTag"`
}

// Build builds the balancing rule
func (r *BalancingRule) Build() (*router.BalancingRule, error) {
	if r == nil {
		return nil, errors.New("负载均衡配置不能为空")
	}
	if strings.TrimSpace(r.Tag) == "" {
		return nil, errors.New("负载均衡标签不能为空")
	}
	if len(r.Selectors) == 0 {
		return nil, errors.New("负载均衡选择器列表不能为空")
	}

	strategy := strings.ToLower(r.Strategy.Type)
	switch strategy {
	case "":
		strategy = strategyRandom
	case strategyRandom, strategyLeastLoad, strategyLeastPing, strategyRoundRobin:
	default:
		return nil, errors.New("未知的负载均衡策略")
	}

	settings := []byte("{}")
	if r.Strategy.Settings != nil {
		settings = ([]byte)(*r.Strategy.Settings)
	}
	rawConfig, err := strategyConfigLoader.LoadWithID(settings, strategy)
	if err != nil {
		return nil, errors.New("无法解析负载均衡策略配置").Base(err)
	}
	var ts proto.Message
	if builder, ok := rawConfig.(Buildable); ok {
		ts, err = builder.Build()
		if err != nil {
			return nil, err
		}
	}

	return &router.BalancingRule{
		Strategy:         strategy,
		StrategySettings: serial.ToTypedMessage(ts),
		FallbackTag:      r.FallbackTag,
		OutboundSelector: r.Selectors,
		Tag:              r.Tag,
	}, nil
}

type RouterConfig struct {
	RuleList       []json.RawMessage `json:"rules"`
	DomainStrategy *string           `json:"domainStrategy"`
	Balancers      []*BalancingRule  `json:"balancers"`
	Script         string            `json:"script"`
}

// RoutingDiagnostics 统计声明的条目（包括无效项）。普通观测和突发观测各算一项。
type RoutingDiagnostics struct {
	RuleCount                int             `json:"ruleCount"`
	BalancerCount            int             `json:"balancerCount"`
	PolicyLevelCount         int             `json:"policyLevelCount"`
	HasSystemPolicy          bool            `json:"hasSystemPolicy"`
	ObservatoryCount         int             `json:"observatoryCount"`
	ObservatorySelectorCount int             `json:"observatorySelectorCount"`
	Warnings                 []ConfigWarning `json:"warnings,omitempty"`
}

// ConfigWarning 仅包含固定字段路径、数组下标和预设提示，不包含配置值或底层错误。
type ConfigWarning struct {
	Path    string `json:"path"`
	Message string `json:"message"`
}

func (d *RoutingDiagnostics) warn(path, message string) {
	d.Warnings = append(d.Warnings, ConfigWarning{Path: path, Message: message})
}

// RoutingDiagnostics 只读检查路由、策略和观测配置的结构。它不加载地理数据、
// 不执行脚本或发起探测，完整的配置检查仍由 Build 完成。
func (c *Config) RoutingDiagnostics() RoutingDiagnostics {
	var d RoutingDiagnostics
	if c == nil {
		return d
	}
	if r := c.RouterConfig; r != nil {
		d.checkRouting(r)
	}
	if p := c.Policy; p != nil {
		d.PolicyLevelCount = len(p.Levels)
		d.HasSystemPolicy = p.System != nil
		for _, level := range p.Levels {
			if level == nil {
				d.warn("policy.levels", "配置中有空的策略等级，构建时会跳过")
				break
			}
		}
	}
	if o := c.Observatory; o != nil {
		d.ObservatoryCount++
		d.ObservatorySelectorCount += len(o.SubjectSelector)
		if o.ProbeInterval < 0 {
			d.warn("observatory.probeInterval", "探测间隔不能为负数")
		}
	}
	if b := c.BurstObservatory; b != nil {
		d.ObservatoryCount++
		d.ObservatorySelectorCount += len(b.SubjectSelector)
		if h := b.HealthCheck; h == nil {
			d.warn("burstObservatory.pingConfig", "缺少健康检查配置")
		} else {
			if h.Timeout < 0 {
				d.warn("burstObservatory.pingConfig.timeout", "健康检查超时时间不能为负数")
			}
			if h.Interval < 0 {
				d.warn("burstObservatory.pingConfig.interval", "健康检查间隔不能为负数")
			}
		}
	}
	return d
}

func (d *RoutingDiagnostics) checkRouting(r *RouterConfig) {
	d.RuleCount = len(r.RuleList)
	d.BalancerCount = len(r.Balancers)
	if r.hasScriptConflict() {
		d.warn("routing.script", "路由脚本不能与域名策略或路由规则同时使用")
	}
	balancers := make(map[string]bool, len(r.Balancers))
	for i, b := range r.Balancers {
		path := fmt.Sprintf("routing.balancers[%d]", i)
		if _, err := b.Build(); err != nil {
			d.warn(path, "负载均衡配置无效，请检查标签、选择器和策略")
			continue
		}
		if balancers[b.Tag] {
			d.warn(path+".tag", "负载均衡标签重复")
		}
		balancers[b.Tag] = true
	}
	tags := make(map[string]bool)
	for i, raw := range r.RuleList {
		path := fmt.Sprintf("routing.rules[%d]", i)
		rule, err := decodeFieldRule(raw)
		if err != nil {
			d.warn(path, "路由规则无效，请检查格式、目标和匹配条件")
			continue
		}
		if rule.RuleTag != "" {
			if tags[rule.RuleTag] {
				d.warn(path+".ruleTag", "路由规则标签重复")
			}
			tags[rule.RuleTag] = true
		}
		if rule.BalancerTag != "" {
			if strings.TrimSpace(rule.OutboundTag) != "" {
				d.warn(path+".balancerTag", "已指定出站标签，负载均衡标签不会生效")
			} else if !balancers[rule.BalancerTag] {
				d.warn(path+".balancerTag", "当前配置中找不到对应的有效负载均衡器")
			}
		}
	}
}

func (c *RouterConfig) hasScriptConflict() bool {
	return c.Script != "" && (c.DomainStrategy != nil || len(c.RuleList) > 0)
}

func (c *RouterConfig) getDomainStrategy() router.Config_DomainStrategy {
	ds := ""
	if c.DomainStrategy != nil {
		ds = *c.DomainStrategy
	}

	switch strings.ToLower(ds) {
	case "ipifnonmatch":
		return router.Config_IpIfNonMatch
	case "ipondemand":
		return router.Config_IpOnDemand
	default:
		return router.Config_AsIs
	}
}

func (c *RouterConfig) Build() (*router.Config, error) {
	if c == nil {
		return nil, errors.New("路由配置不能为空")
	}
	config := new(router.Config)

	if c.hasScriptConflict() {
		return nil, errors.New("routing script cannot be used with domainStrategy or rules")
	}
	config.Script = c.Script

	config.DomainStrategy = c.getDomainStrategy()

	for i, rawRule := range c.RuleList {
		rule, err := parseRule(rawRule)
		if err != nil {
			return nil, errors.New("第 ", i+1, " 条路由规则无效").Base(err)
		}
		config.Rule = append(config.Rule, rule)
	}

	for i, rawBalancer := range c.Balancers {
		balancer, err := rawBalancer.Build()
		if err != nil {
			return nil, errors.New("第 ", i+1, " 个负载均衡配置无效").Base(err)
		}
		config.BalancingRule = append(config.BalancingRule, balancer)
	}

	return config, nil
}

type RouterRule struct {
	RuleTag     string `json:"ruleTag"`
	OutboundTag string `json:"outboundTag"`
	BalancerTag string `json:"balancerTag"`
}

type WebhookRuleConfig struct {
	URL           string            `json:"url"`
	Deduplication uint32            `json:"deduplication"`
	Headers       map[string]string `json:"headers"`
}

// A value field distinguishes an omitted condition from explicit null. Both
// null and an empty list would otherwise silently drop the domain constraint.
type routingDomainList StringList

func (l *routingDomainList) UnmarshalJSON(data []byte) error {
	if err := (*StringList)(l).UnmarshalJSON(data); err != nil {
		return err
	}
	if len(*l) == 0 {
		return errors.New("路由规则的域名列表不能为空")
	}
	for _, pattern := range *l {
		if strings.TrimSpace(pattern) == "" {
			return errors.New("路由规则的域名不能为空")
		}
	}
	return nil
}

type fieldRule struct {
	RouterRule
	Domain     routingDomainList  `json:"domain"`
	Domains    routingDomainList  `json:"domains"`
	IP         *StringList        `json:"ip"`
	Port       *PortList          `json:"port"`
	Network    *NetworkList       `json:"network"`
	SourceIP   *StringList        `json:"sourceIP"`
	Source     *StringList        `json:"source"`
	SourcePort *PortList          `json:"sourcePort"`
	User       *StringList        `json:"user"`
	VlessRoute *PortList          `json:"vlessRoute"`
	InboundTag *StringList        `json:"inboundTag"`
	Protocols  *StringList        `json:"protocol"`
	Attributes map[string]string  `json:"attrs"`
	LocalIP    *StringList        `json:"localIP"`
	LocalPort  *PortList          `json:"localPort"`
	Process    *StringList        `json:"process"`
	LocalOS    *StringList        `json:"localOS"`
	Webhook    *WebhookRuleConfig `json:"webhook"`
}

// 检查匹配条件时遵循构建时的别名优先级，避免加载地理数据文件。
func (r *fieldRule) validateConditions() error {
	hasCondition := len(r.Domain) > 0 || len(r.Domains) > 0
	for _, pattern := range r.Attributes {
		if _, err := regexp.Compile(pattern); err != nil {
			return errors.New("路由规则的属性正则表达式无效")
		}
		hasCondition = true
	}
	for _, ports := range []*PortList{r.Port, r.SourcePort, r.LocalPort, r.VlessRoute} {
		if ports == nil {
			continue
		}
		for _, interval := range ports.Range {
			if interval.From > interval.To || interval.To > math.MaxUint16 {
				return errors.New("路由规则的端口范围无效")
			}
			hasCondition = true
		}
	}
	if r.Network != nil {
		for _, network := range *r.Network {
			if network.Build() == net.Network_Unknown {
				return errors.New("路由规则的网络类型无效")
			}
			hasCondition = true
		}
	}
	if hasCondition {
		return nil
	}
	for _, list := range []*StringList{r.IP, r.SourceIP, r.LocalIP, r.User, r.InboundTag, r.Protocols, r.Process, r.LocalOS} {
		if list != nil {
			for _, value := range *list {
				if strings.TrimSpace(value) != "" {
					return nil
				}
			}
		}
	}
	return errors.New("路由规则缺少匹配条件")
}

func decodeFieldRule(msg json.RawMessage) (*fieldRule, error) {
	r := new(fieldRule)
	if err := json.Unmarshal(msg, r); err != nil {
		return nil, errors.New("无法解析路由规则").Base(err)
	}
	if strings.TrimSpace(r.OutboundTag) == "" && strings.TrimSpace(r.BalancerTag) == "" {
		return nil, errors.New("路由规则缺少出站标签或负载均衡标签")
	}
	if r.SourceIP == nil {
		r.SourceIP = r.Source
	}
	if err := r.validateConditions(); err != nil {
		return nil, err
	}
	return r, nil
}

func parseRule(msg json.RawMessage) (*router.RoutingRule, error) {
	rawFieldRule, err := decodeFieldRule(msg)
	if err != nil {
		return nil, err
	}
	rule := new(router.RoutingRule)
	rule.RuleTag = rawFieldRule.RuleTag
	if strings.TrimSpace(rawFieldRule.OutboundTag) != "" {
		rule.TargetTag = &router.RoutingRule_Tag{
			Tag: rawFieldRule.OutboundTag,
		}
	} else {
		rule.TargetTag = &router.RoutingRule_BalancingTag{
			BalancingTag: rawFieldRule.BalancerTag,
		}
	}

	// Validate both spellings, retaining the existing precedence of domains.
	for _, patterns := range []routingDomainList{rawFieldRule.Domain, rawFieldRule.Domains} {
		if patterns == nil {
			continue
		}
		rules, err := geodata.ParseDomainRules(patterns, geodata.Domain_Substr)
		if err != nil {
			return nil, err
		}
		for _, domain := range rules {
			custom := domain.GetCustom()
			if custom == nil {
				continue
			}
			if strings.TrimSpace(custom.Value) == "" {
				return nil, errors.New("路由规则的域名模式不能为空")
			}
			if custom.Type == geodata.Domain_Regex {
				if _, err := regexp.Compile(custom.Value); err != nil {
					return nil, errors.New("路由规则的域名正则表达式无效")
				}
			}
		}
		rule.Domain = rules
	}

	if rawFieldRule.IP != nil {
		rules, err := geodata.ParseIPRules(*rawFieldRule.IP)
		if err != nil {
			return nil, err
		}
		rule.Ip = rules
	}

	if rawFieldRule.Port != nil {
		rule.PortList = rawFieldRule.Port.Build()
	}

	if rawFieldRule.Network != nil {
		rule.Networks = rawFieldRule.Network.Build()
	}

	if rawFieldRule.SourceIP != nil {
		rules, err := geodata.ParseIPRules(*rawFieldRule.SourceIP)
		if err != nil {
			return nil, err
		}
		rule.SourceIp = rules
	}

	if rawFieldRule.SourcePort != nil {
		rule.SourcePortList = rawFieldRule.SourcePort.Build()
	}

	if rawFieldRule.LocalIP != nil {
		rules, err := geodata.ParseIPRules(*rawFieldRule.LocalIP)
		if err != nil {
			return nil, err
		}
		rule.LocalIp = rules
	}

	if rawFieldRule.LocalPort != nil {
		rule.LocalPortList = rawFieldRule.LocalPort.Build()
	}

	if rawFieldRule.User != nil {
		for _, s := range *rawFieldRule.User {
			rule.UserEmail = append(rule.UserEmail, s)
		}
	}

	if rawFieldRule.VlessRoute != nil {
		rule.VlessRouteList = rawFieldRule.VlessRoute.Build()
	}

	if rawFieldRule.InboundTag != nil {
		for _, s := range *rawFieldRule.InboundTag {
			rule.InboundTag = append(rule.InboundTag, s)
		}
	}

	if rawFieldRule.Protocols != nil {
		for _, s := range *rawFieldRule.Protocols {
			rule.Protocol = append(rule.Protocol, s)
		}
	}

	if len(rawFieldRule.Attributes) > 0 {
		rule.Attributes = rawFieldRule.Attributes
	}

	if rawFieldRule.Process != nil && len(*rawFieldRule.Process) > 0 {
		rule.Process = *rawFieldRule.Process
	}

	if rawFieldRule.LocalOS != nil && len(*rawFieldRule.LocalOS) > 0 {
		rule.LocalOs = *rawFieldRule.LocalOS
	}

	if rawFieldRule.Webhook != nil && rawFieldRule.Webhook.URL != "" {
		rule.Webhook = &router.WebhookConfig{
			Url:           rawFieldRule.Webhook.URL,
			Deduplication: rawFieldRule.Webhook.Deduplication,
			Headers:       rawFieldRule.Webhook.Headers,
		}
	}

	return rule, nil
}
