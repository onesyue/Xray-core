package hysteria

import (
	"context"
	"fmt"
	"math"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/proxy/hysteria/account"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/hysteria"
	"google.golang.org/protobuf/proto"
)

func policyFromContext(ctx context.Context) (policy.Manager, error) {
	stream, _ := session.StreamSettingsFromContext(ctx).(*internet.MemoryStreamConfig)
	if stream == nil {
		return nil, fmt.Errorf("hysteria: missing stream settings")
	}
	transport, _ := stream.ProtocolSettings.(*hysteria.Config)
	if transport == nil {
		return nil, fmt.Errorf("not hysteria transport")
	}
	instance := core.FromContext(ctx)
	if instance == nil {
		return nil, fmt.Errorf("hysteria: missing core instance")
	}
	manager, _ := instance.GetFeature(policy.ManagerType()).(policy.Manager)
	if manager == nil {
		return nil, fmt.Errorf("hysteria: missing policy manager")
	}
	return manager, nil
}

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
		if a != nil && validDomain(a.Domain) {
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
	var seen account.Validator
	for i, user := range c.Users {
		raw := user.GetAccount()
		var a account.Account
		if raw.GetType() != serial.GetMessageType(&a) || proto.Unmarshal(raw.Value, &a) != nil || a.Auth == "" {
			return fmt.Errorf("hysteria: invalid users[%d].account", i)
		}
		if err := seen.Add(&protocol.MemoryUser{Account: &account.MemoryAccount{Auth: a.Auth}}); err != nil {
			return fmt.Errorf("hysteria: duplicate users[%d].account", i)
		}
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
