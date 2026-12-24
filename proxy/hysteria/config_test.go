package hysteria

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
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

func TestHysteriaConstructors(t *testing.T) {
	_, err := NewClient(t.Context(), nil)
	require.Error(t, err)
	_, err = NewServer(t.Context(), nil)
	require.Error(t, err)

	client := &ClientConfig{Server: &protocol.ServerEndpoint{Address: net.NewIPOrDomain(net.LocalHostIPv6), Port: 443}}
	instance := new(core.Instance)
	base := context.WithValue(t.Context(), core.XrayKey(1), instance)
	stream := &internet.MemoryStreamConfig{ProtocolSettings: &hysteria.Config{}}
	ctx := session.ContextWithStreamSettings(base, stream)
	for name, bad := range map[string]context.Context{
		"missing stream": base,
		"nil stream":     session.ContextWithStreamSettings(base, (*internet.MemoryStreamConfig)(nil)),
		"nil protocol":   session.ContextWithStreamSettings(base, &internet.MemoryStreamConfig{ProtocolSettings: (*hysteria.Config)(nil)}),
		"missing core":   session.ContextWithStreamSettings(t.Context(), stream),
		"missing policy": ctx,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := NewClient(bad, client)
			require.Error(t, err)
			_, err = NewServer(bad, &ServerConfig{})
			require.Error(t, err)
		})
	}
	require.NoError(t, instance.AddFeature(policy.DefaultManager{}))
	_, err = NewClient(ctx, client)
	require.NoError(t, err)
	_, err = NewServer(ctx, &ServerConfig{})
	require.NoError(t, err)
}

func TestHysteriaEndpointBoundaries(t *testing.T) {
	for _, host := range []string{".", ".test", "a..test", "test..", "-bad", "a:80", "a/b", "a\vtest", "a\u3000test", strings.Repeat("a", 64)} {
		t.Run(host, func(t *testing.T) {
			addr := net.DomainAddress(host)
			c := &ClientConfig{Server: &protocol.ServerEndpoint{Address: net.NewIPOrDomain(addr), Port: 443}}
			require.Error(t, c.Validate())
			require.False(t, validTarget(net.TCPDestination(addr, 443)))
			_, err := parseTarget(net.Network_UDP, host+":443")
			require.Error(t, err)
		})
	}
	for _, addr := range []string{"EXAMPLE.test.:1", "127.0.0.1:53", "[::1]:65535"} {
		dest, err := parseTarget(net.Network_UDP, addr)
		require.NoError(t, err)
		require.True(t, validTarget(dest))
		require.Equal(t, addr, dest.NetAddr())
	}
}

func TestClientConfigDiagnostics(t *testing.T) {
	address := net.NewIPOrDomain(net.DomainAddress("private.example"))
	c := &ClientConfig{Server: &protocol.ServerEndpoint{Address: address, Port: 65535}}
	before := proto.Clone(c)
	require.NoError(t, c.Validate())
	require.Equal(t, "hysteria outbound server=true port=65535", c.DiagnosticSummary())
	require.True(t, proto.Equal(c, before))
	require.Error(t, (*ClientConfig)(nil).Validate())
	require.NotEmpty(t, (*ClientConfig)(nil).DiagnosticSummary())
	require.Error(t, new(ClientConfig).Validate())
	for _, test := range []struct {
		name    string
		address *net.IPOrDomain
		port    uint32
	}{
		{"missing address", nil, 443},
		{"short IP", &net.IPOrDomain{Address: &net.IPOrDomain_Ip{Ip: []byte{1}}}, 443},
		{"blank domain", net.NewIPOrDomain(net.DomainAddress(" ")), 443},
		{"missing port", address, 0},
		{"port overflow", address, 65536},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := &ClientConfig{Server: &protocol.ServerEndpoint{Address: test.address, Port: test.port}}
			require.Error(t, c.Validate())
		})
	}
}

func TestServerConfigDiagnostics(t *testing.T) {
	user := &protocol.User{Email: "private@example.org", Account: serial.ToTypedMessage(&account.Account{Auth: "private-token"})}
	c := &ServerConfig{Users: []*protocol.User{user}}
	before := proto.Clone(c)
	require.NoError(t, c.Validate())
	require.Equal(t, "hysteria inbound users=1", c.DiagnosticSummary())
	require.True(t, proto.Equal(c, before))
	require.NoError(t, new(ServerConfig).Validate())
	require.Error(t, (*ServerConfig)(nil).Validate())
	require.NotEmpty(t, (*ServerConfig)(nil).DiagnosticSummary())
	for _, test := range []struct {
		name string
		user *protocol.User
	}{
		{"nil", nil},
		{"empty", &protocol.User{Account: serial.ToTypedMessage(&account.Account{})}},
		{"wrong type", &protocol.User{Account: serial.ToTypedMessage(&ClientConfig{})}},
		{"corrupt", &protocol.User{Account: &serial.TypedMessage{Type: user.Account.Type, Value: []byte{0xff}}}},
		{"duplicate", user},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := &ServerConfig{Users: []*protocol.User{user, test.user}}
			err := c.Validate()
			require.ErrorContains(t, err, "users[1]")
			require.NotContains(t, err.Error()+c.DiagnosticSummary(), "private")
		})
	}
}

func TestServerConfigRejectsUUIDAliases(t *testing.T) {
	c := new(ServerConfig)
	for _, auth := range []string{"01234567-89ab-1234-89ab-0123456789ab", "01234567-89AB-5678-89AB-0123456789AB"} {
		c.Users = append(c.Users, &protocol.User{Account: serial.ToTypedMessage(&account.Account{Auth: auth})})
	}
	require.ErrorContains(t, c.Validate(), "duplicate users[1]")
}
