package router

import (
	"github.com/xtls/xray-core/common/errors"
	routing_session "github.com/xtls/xray-core/features/routing/session"
)

// RuleResult is the outcome of evaluating one rule against offline session data.
type RuleResult string

const (
	RuleMatched       RuleResult = "matched"
	RuleNotMatched    RuleResult = "not matched"
	RuleIndeterminate RuleResult = "indeterminate"
)

// RuleExplanation identifies a rule by its tags and position in the result slice.
// Condition names the first failed or unavailable check. It is empty on a match.
type RuleExplanation struct {
	RuleTag     string
	OutboundTag string
	BalancerTag string
	Result      RuleResult
	Condition   string
}

// ExplainRules evaluates every configured rule independently in routing order,
// including rules shadowed by earlier matches. It takes a plain session so IP
// getters cannot initiate DNS queries. It never runs scripts, looks up processes,
// selects a balanced outbound or fires webhooks. The caller must keep the
// supplied session stable while it is being inspected.
func (r *Router) ExplainRules(ctx *routing_session.Context) ([]RuleExplanation, error) {
	if ctx == nil {
		return nil, errors.New("missing routing session")
	}
	if r.script != nil {
		return nil, errors.New("script routing cannot be explained offline")
	}

	// ReloadRules publishes these two immutable collections under the same lock.
	r.mu.Lock()
	rules, balancers := r.rules.Load(), r.balancers.Load()
	r.mu.Unlock()
	if rules == nil || balancers == nil {
		return nil, errors.New("router is not initialized")
	}

	tags := make(map[*Balancer]string, len(*balancers))
	for tag, b := range *balancers {
		tags[b] = tag
	}

	results := make([]RuleExplanation, len(*rules))
	for i, rule := range *rules {
		out := &results[i]
		out.RuleTag = rule.RuleTag
		out.OutboundTag = rule.Tag
		out.BalancerTag = tags[rule.Balancer]
		chain, ok := rule.Condition.(*ConditionChan)
		if !ok {
			out.Result, out.Condition = RuleIndeterminate, "unknown"
			continue
		}
		for _, cond := range *chain {
			out.Condition, out.Result = explainCondition(cond, ctx, r.domainStrategy)
			if out.Result != RuleMatched {
				break
			}
		}
	}
	return results, nil
}

// Only explicitly recognized, side-effect-free matchers may run offline.
func explainCondition(cond Condition, ctx *routing_session.Context, strategy Config_DomainStrategy) (string, RuleResult) {
	var field string
	miss := RuleNotMatched
	switch m := cond.(type) {
	case *LocalOSMatcher:
		field = "localOS"
	case *InboundTagMatcher:
		field = "inboundTag"
	case NetworkMatcher:
		field = "network"
	case *ProtocolMatcher:
		field = "protocol"
	case *PortMatcher:
		field = [...]string{
			MatcherAsType_Local: "localPort", MatcherAsType_Source: "sourcePort",
			MatcherAsType_Target: "port", MatcherAsType_VlessRoute: "vlessRoute",
		}[m.asType]
	case *UserMatcher:
		field = "user"
	case *AttributeMatcher:
		field = "attributes"
	case *IPMatcher:
		field = [...]string{
			MatcherAsType_Local: "localIP", MatcherAsType_Source: "sourceIP", MatcherAsType_Target: "ip",
		}[m.asType]
		if m.asType == MatcherAsType_Target && !ctx.GetSkipDNSResolve() && ctx.GetTargetDomain() != "" {
			switch strategy {
			case Config_IpOnDemand:
				// DNS takes precedence even when the original target has an IP.
				return field, RuleIndeterminate
			case Config_IpIfNonMatch:
				// A miss on the original IP could match on a DNS retry.
				miss = RuleIndeterminate
			}
		}
	case *DomainMatcher:
		field = "domain"
	case *ProcessNameMatcher:
		return "process", RuleIndeterminate
	default:
		return "unknown", RuleIndeterminate
	}
	if !cond.Apply(ctx) {
		return field, miss
	}
	return "", RuleMatched
}
