package masque

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/masque"
	"github.com/xtls/xray-core/transport/internet/tls"
	"google.golang.org/protobuf/proto"
)

func TestConstructorsRejectMissingSettings(t *testing.T) {
	_, err := NewClient(t.Context(), nil)
	require.ErrorContains(t, err, "server")
	_, err = NewServer(t.Context(), nil)
	require.ErrorContains(t, err, "config")
	client := &ClientConfig{Server: &protocol.ServerEndpoint{Port: 443}}
	_, err = NewClient(t.Context(), client)
	require.ErrorContains(t, err, "address")
	client.Server.Address = net.NewIPOrDomain(net.LocalHostIP)
	server := &ServerConfig{Address: []string{"10.0.0.1/30"}}
	for _, test := range []struct {
		name     string
		settings *internet.MemoryStreamConfig
		want     string
	}{
		{"nil stream", nil, "stream"},
		{"nil transport", &internet.MemoryStreamConfig{ProtocolSettings: (*masque.Config)(nil)}, "transport"},
		{"missing features", &internet.MemoryStreamConfig{ProtocolSettings: &masque.Config{}, SecuritySettings: &tls.Config{}}, "missing"},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := session.ContextWithStreamSettings(t.Context(), test.settings)
			_, err := NewClient(ctx, client)
			require.ErrorContains(t, err, test.want)
			_, err = NewServer(ctx, server)
			require.ErrorContains(t, err, test.want)
		})
	}
}

func TestClientConfigDiagnostics(t *testing.T) {
	require.Error(t, (*ClientConfig)(nil).Validate())
	require.NotEmpty(t, (*ClientConfig)(nil).DiagnosticSummary())
	require.Error(t, new(ClientConfig).Validate())
	s := &protocol.ServerEndpoint{Address: net.NewIPOrDomain(net.ParseAddress("2001:db8::1")), Port: 443}
	c := &ClientConfig{Server: s}
	require.NoError(t, c.Validate())
	require.Empty(t, c.RemoteDns)
	c.RemoteDns = []string{"192.0.2.1", "2001:db8::2"}
	before := proto.Clone(c)
	require.NoError(t, c.Validate())
	require.Equal(t, "masque outbound server=true port=443 remote_dns=2", c.DiagnosticSummary())
	require.True(t, proto.Equal(before, c))
	c.RemoteDns[1] = "private.example"
	err := c.Validate()
	require.ErrorContains(t, err, "remote_dns[1]")
	require.NotContains(t, err.Error(), "private")
	c.RemoteDns = nil
	s.Port = 65536
	require.ErrorContains(t, c.Validate(), "port")
	s.Port = 0
	require.ErrorContains(t, c.Validate(), "port")
	s.Port = 443
	s.Address = &net.IPOrDomain{Address: (*net.IPOrDomain_Ip)(nil)}
	require.ErrorContains(t, c.Validate(), "address")
}

func TestServerConfigDiagnostics(t *testing.T) {
	user := func(email string) *protocol.User {
		return &protocol.User{Email: email, Account: serial.ToTypedMessage(&Account{Password: "private-password"})}
	}
	address := []string{"10.0.0.1/30", "fd00::1/126"}
	c := &ServerConfig{Address: address, Users: []*protocol.User{user("private@example.org")}, Mtu: 1280}
	before := proto.Clone(c)
	require.NoError(t, c.Validate())
	require.Equal(t, "masque inbound users=1 pools=2 mtu=1280", c.DiagnosticSummary())
	require.True(t, proto.Equal(before, c))
	require.NoError(t, (&ServerConfig{Address: address}).Validate())
	for _, test := range []struct {
		name string
		c    *ServerConfig
	}{
		{"nil", nil},
		{"no pool", &ServerConfig{}},
		{"invalid address", &ServerConfig{Address: []string{"private"}}},
		{"network address", &ServerConfig{Address: []string{"10.0.0.0/24"}}},
		{"duplicate family", &ServerConfig{Address: []string{"10.0.0.1/24", "10.1.0.1/24"}}},
		{"small mtu", &ServerConfig{Address: address, Mtu: 1279}},
		{"large mtu", &ServerConfig{Address: address, Mtu: 65536}},
		{"nil user", &ServerConfig{Address: address, Users: []*protocol.User{nil}}},
		{"invalid email", &ServerConfig{Address: address, Users: []*protocol.User{user("private:name")}}},
		{"duplicate email", &ServerConfig{Address: address, Users: []*protocol.User{user("Private"), user("private")}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := test.c.Validate()
			require.Error(t, err)
			require.NotEmpty(t, test.c.DiagnosticSummary())
			require.NotContains(t, err.Error()+test.c.DiagnosticSummary(), "private")
		})
	}
}
