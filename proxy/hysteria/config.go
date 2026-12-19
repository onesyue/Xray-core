package hysteria

import (
	"fmt"
	"math"
	"strings"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/proxy/hysteria/account"
	"google.golang.org/protobuf/proto"
)

// Validate checks the outbound endpoint without resolving or dialing it.
func (c *ClientConfig) Validate() error {
	s := c.GetServer()
	if s == nil {
		return fmt.Errorf("hysteria: missing server")
	}
	if s.Port == 0 || s.Port > math.MaxUint16 {
		return fmt.Errorf("hysteria: invalid server.port")
	}
	switch a := s.Address.GetAddress().(type) {
	case *net.IPOrDomain_Ip:
		if a != nil && (len(a.Ip) == 4 || len(a.Ip) == 16) {
			return nil
		}
	case *net.IPOrDomain_Domain:
		if a != nil && a.Domain != "" && !strings.ContainsAny(a.Domain, " \t\r\n\x00") {
			return nil
		}
	}
	return fmt.Errorf("hysteria: invalid server.address")
}

// DiagnosticSummary omits the server address and user data.
func (c *ClientConfig) DiagnosticSummary() string {
	if c == nil {
		return "hysteria outbound config=nil"
	}
	return fmt.Sprintf("hysteria outbound server=%t port=%d", c.Server != nil, c.Server.GetPort())
}

// Validate checks inbound credentials without registering users.
func (c *ServerConfig) Validate() error {
	if c == nil {
		return fmt.Errorf("hysteria: missing config")
	}
	seen := make(map[string]bool, len(c.Users))
	for i, user := range c.Users {
		raw := user.GetAccount()
		var a account.Account
		if raw.GetType() != serial.GetMessageType(&a) || proto.Unmarshal(raw.Value, &a) != nil || a.Auth == "" {
			return fmt.Errorf("hysteria: invalid users[%d].account", i)
		}
		if seen[a.Auth] {
			return fmt.Errorf("hysteria: duplicate users[%d].account", i)
		}
		seen[a.Auth] = true
	}
	return nil
}

// DiagnosticSummary reports only the number of configured inbound users.
func (c *ServerConfig) DiagnosticSummary() string {
	if c == nil {
		return "hysteria inbound config=nil"
	}
	return fmt.Sprintf("hysteria inbound users=%d", len(c.Users))
}
