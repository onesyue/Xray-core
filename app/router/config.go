package router

import (
	"context"
	"math"
	"regexp"
	"slices"
	"strings"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/features/routing"
)

type Rule struct {
	Tag       string
	RuleTag   string
	Balancer  *Balancer
	Condition Condition
	Webhook   *WebhookNotifier
}

func (r *Rule) GetTag() (string, error) {
	if r.Balancer != nil {
		return r.Balancer.PickOutbound()
	}
	return r.Tag, nil
}

// Apply checks rule matching of current routing context.
func (r *Rule) Apply(ctx routing.Context) bool {
	return r != nil && !isNilMatcher(r.Condition) && r.Condition.Apply(ctx)
}

func (rr *RoutingRule) BuildCondition() (Condition, error) {
	if rr == nil {
		return nil, errors.New("missing routing rule")
	}
	conds := NewConditionChan()

	if len(rr.LocalOs) > 0 {
		conds.Add(NewLocalOSMatcher(rr.LocalOs))
	}

	if len(rr.InboundTag) > 0 {
		conds.Add(NewInboundTagMatcher(rr.InboundTag))
	}

	if len(rr.Networks) > 0 {
		for _, n := range rr.Networks {
			if n != net.Network_TCP && n != net.Network_UDP && n != net.Network_UNIX {
				return nil, errors.New("invalid routing network")
			}
		}
		conds.Add(NewNetworkMatcher(rr.Networks))
	}

	if len(rr.Protocol) > 0 {
		conds.Add(NewProtocolMatcher(rr.Protocol))
	}

	for _, ports := range []struct {
		list   *net.PortList
		asType MatcherAsType
	}{
		{rr.PortList, MatcherAsType_Target},
		{rr.SourcePortList, MatcherAsType_Source},
		{rr.LocalPortList, MatcherAsType_Local},
		{rr.VlessRouteList, MatcherAsType_VlessRoute},
	} {
		if ports.list == nil {
			continue
		}
		for _, interval := range ports.list.Range {
			if interval == nil || interval.From > interval.To || interval.To > math.MaxUint16 {
				return nil, errors.New("invalid routing port range")
			}
		}
		conds.Add(NewPortMatcher(ports.list, ports.asType))
	}

	if len(rr.UserEmail) > 0 {
		conds.Add(NewUserMatcher(rr.UserEmail))
	}

	if len(rr.Attributes) > 0 {
		configuredKeys := make(map[string]*regexp.Regexp)
		for key, value := range rr.Attributes {
			pattern, err := regexp.Compile(value)
			if err != nil {
				return nil, errors.New("invalid routing attribute regexp").Base(err)
			}
			configuredKeys[strings.ToLower(key)] = pattern
		}
		conds.Add(&AttributeMatcher{configuredKeys})
	}

	if len(rr.Ip) > 0 {
		cond, err := NewIPMatcher(rr.Ip, MatcherAsType_Target)
		if err != nil {
			return nil, err
		}
		conds.Add(cond)
	}

	if len(rr.SourceIp) > 0 {
		cond, err := NewIPMatcher(rr.SourceIp, MatcherAsType_Source)
		if err != nil {
			return nil, err
		}
		conds.Add(cond)
	}

	if len(rr.LocalIp) > 0 {
		cond, err := NewIPMatcher(rr.LocalIp, MatcherAsType_Local)
		if err != nil {
			return nil, err
		}
		conds.Add(cond)
		errors.LogWarning(context.Background(), "Due to some limitations, in UDP connections, localIP is always equal to listen interface IP, so \"localIP\" rule condition does not work properly on UDP inbound connections that listen on all interfaces")
	}

	if len(rr.Domain) > 0 {
		cond, err := NewDomainMatcher(rr.Domain)
		if err != nil {
			return nil, err
		}
		conds.Add(cond)
	}

	if len(rr.Process) > 0 {
		conds.Add(NewProcessNameMatcher(rr.Process))
	}

	if conds.Len() == 0 {
		return nil, errors.New("this rule has no effective fields")
	}

	return conds, nil
}

// Build builds the balancing rule
func (br *BalancingRule) Build(ohm outbound.Manager, dispatcher routing.Dispatcher) (*Balancer, error) {
	if br == nil || strings.TrimSpace(br.Tag) == "" {
		return nil, errors.New("empty balancer tag")
	}
	// A single empty prefix selects all tagged outbounds.
	if len(br.OutboundSelector) == 0 {
		return nil, errors.New("no outbound selectors")
	}
	b := &Balancer{
		selectors:   slices.Clone(br.OutboundSelector),
		fallbackTag: br.FallbackTag,
		ohm:         ohm,
	}
	switch strings.ToLower(br.Strategy) {
	case "leastping":
		b.strategy = &LeastPingStrategy{}
	case "roundrobin":
		b.strategy = &RoundRobinStrategy{FallbackTag: br.FallbackTag}
	case "leastload":
		i, err := br.StrategySettings.GetInstance()
		if err != nil {
			return nil, err
		}
		s, ok := i.(*StrategyLeastLoadConfig)
		if !ok {
			return nil, errors.New("not a StrategyLeastLoadConfig")
		}
		b.strategy = NewLeastLoadStrategy(s)
	case "random", "":
		b.strategy = &RandomStrategy{FallbackTag: br.FallbackTag}
	default:
		return nil, errors.New("unrecognized balancer type")
	}
	return b, nil
}
