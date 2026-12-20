package hysteria

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/proxy/hysteria/account"
	"google.golang.org/protobuf/proto"
)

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
