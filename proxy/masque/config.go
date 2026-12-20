package masque

import (
	"fmt"
	"math"
	"net/netip"
	"strings"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
)

// Validate checks the outbound endpoint and explicit resolvers without dialing.
func (c *ClientConfig) Validate() error {
	s := c.GetServer()
	if s == nil {
		return fmt.Errorf("masque: missing server")
	}
	if s.Port == 0 || s.Port > math.MaxUint16 {
		return fmt.Errorf("masque: invalid server.port")
	}
	valid := false
	switch a := s.Address.GetAddress().(type) {
	case *net.IPOrDomain_Ip:
		valid = a != nil && (len(a.Ip) == 4 || len(a.Ip) == 16)
	case *net.IPOrDomain_Domain:
		valid = a != nil && a.Domain != "" && !strings.ContainsAny(a.Domain, " \t\r\n\x00")
	}
	if !valid {
		return fmt.Errorf("masque: invalid server.address")
	}
	for i, dns := range c.RemoteDns {
		if _, err := netip.ParseAddr(dns); err != nil {
			return fmt.Errorf("masque: invalid remote_dns[%d]", i)
		}
	}
	return nil
}

// DiagnosticSummary counts explicit resolvers and omits endpoint and resolver addresses.
func (c *ClientConfig) DiagnosticSummary() string {
	if c == nil {
		return "masque outbound config=nil"
	}
	return fmt.Sprintf("masque outbound server=%t port=%d remote_dns=%d", c.Server != nil, c.Server.GetPort(), len(c.RemoteDns))
}

// Validate checks address pools and users with isolated state, without starting a server.
func (c *ServerConfig) Validate() error {
	if c == nil || len(c.Address) == 0 {
		return fmt.Errorf("masque: missing address")
	}
	if c.Mtu != 0 && (c.Mtu < 1280 || c.Mtu > math.MaxUint16) {
		return fmt.Errorf("masque: invalid mtu")
	}
	var v4, v6 bool
	for i, address := range c.Address {
		p, err := netip.ParsePrefix(address)
		if err != nil {
			return fmt.Errorf("masque: invalid address[%d]", i)
		}
		if _, err := newAddressPool(p); err != nil {
			return fmt.Errorf("masque: unusable address[%d]", i)
		}
		if p.Addr().Is4() && v4 || p.Addr().Is6() && v6 {
			return fmt.Errorf("masque: duplicate address family at address[%d]", i)
		}
		v4 = v4 || p.Addr().Is4()
		v6 = v6 || p.Addr().Is6()
	}
	users := newValidator()
	for i, user := range c.Users {
		if user.GetAccount().GetType() != serial.GetMessageType(&Account{}) {
			return fmt.Errorf("masque: invalid users[%d].account", i)
		}
		u, err := user.ToMemoryUser()
		if err != nil || users.add(u) != nil {
			return fmt.Errorf("masque: invalid users[%d]", i)
		}
	}
	return nil
}

// DiagnosticSummary omits pool addresses, user identities and credentials.
func (c *ServerConfig) DiagnosticSummary() string {
	if c == nil {
		return "masque inbound config=nil"
	}
	return fmt.Sprintf("masque inbound users=%d pools=%d mtu=%d", len(c.Users), len(c.Address), c.Mtu)
}
