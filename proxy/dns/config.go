package dns

import (
	"fmt"
	"math"
	"strings"

	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
)

// Validate checks the outbound configuration without loading domain lists.
// Each unset rewrite field inherits the corresponding original destination field.
func (c *Config) Validate() error {
	if c == nil {
		return fmt.Errorf("dns: missing config")
	}
	if s := c.RewriteServer; s != nil {
		switch s.Network {
		case net.Network_Unknown, net.Network_TCP, net.Network_UDP, net.Network_UNIX:
		default:
			return fmt.Errorf("dns: invalid rewrite_server.network")
		}
		if s.Port > math.MaxUint16 {
			return fmt.Errorf("dns: invalid rewrite_server.port")
		}
		if s.Address != nil && !validRewriteAddress(s.Address) {
			return fmt.Errorf("dns: invalid rewrite_server.address")
		}
	}
	for i, r := range c.Rule {
		if r == nil {
			return fmt.Errorf("dns: missing rule[%d]", i)
		}
		switch r.Action {
		case RuleAction_Direct, RuleAction_Drop, RuleAction_Return, RuleAction_Hijack:
		default:
			return fmt.Errorf("dns: invalid rule[%d].action", i)
		}
		if r.RCode > math.MaxUint16 {
			return fmt.Errorf("dns: invalid rule[%d].r_code", i)
		}
		for j, q := range r.QType {
			if q < 0 || q > math.MaxUint16 {
				return fmt.Errorf("dns: invalid rule[%d].q_type[%d]", i, j)
			}
		}
		for j, d := range r.Domain {
			switch v := d.GetValue().(type) {
			case *geodata.DomainRule_Custom:
				if v != nil && v.Custom != nil {
					continue
				}
			case *geodata.DomainRule_Geosite:
				if v != nil && v.Geosite != nil {
					continue
				}
			}
			return fmt.Errorf("dns: invalid rule[%d].domain[%d]", i, j)
		}
	}
	return nil
}

func validRewriteAddress(address *net.IPOrDomain) bool {
	switch a := address.GetAddress().(type) {
	case *net.IPOrDomain_Ip:
		return a != nil && (len(a.Ip) == 4 || len(a.Ip) == 16)
	case *net.IPOrDomain_Domain:
		return a != nil && a.Domain != "" && !strings.ContainsAny(a.Domain, " \t\r\n\x00")
	}
	return false
}

// DiagnosticSummary describes the configured policy without disclosing addresses or rules.
func (c *Config) DiagnosticSummary() string {
	if c == nil {
		return "dns outbound config=nil"
	}
	s := c.RewriteServer
	return fmt.Sprintf("dns outbound rules=%d level=%d rewrite_network=%s rewrite_address=%t rewrite_port=%d",
		len(c.Rule), c.UserLevel, s.GetNetwork(), s.GetAddress() != nil, s.GetPort())
}

// DiagnosticSummary reports the initialized handler's policy without doing a lookup.
func (h *Handler) DiagnosticSummary() string {
	if h == nil {
		return "dns handler=nil"
	}
	s := h.rewriteServer
	return fmt.Sprintf("dns handler rules=%d rewrite_network=%s rewrite_address=%t rewrite_port=%d idle=%s own_link_verifier=%t",
		len(h.rules), s.Network, s.Address != nil, s.Port, h.timeout, h.ownLinkVerifier != nil)
}
