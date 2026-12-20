package tun

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestConfigDiagnostics(t *testing.T) {
	require.NoError(t, new(Config).Validate())
	c := &Config{
		Name: "private", MTU: 1500, Gateway: []string{"10.0.0.1/24", "fd00::1/64"},
		DNS: []string{"10.0.0.1"}, AutoSystemRoutingTable: []string{"0.0.0.0/0"},
		AutoSystemDnsToGateway: true, AutoSystemWfpBlockLeak: []string{"dns"},
	}
	before := proto.Clone(c)
	require.NoError(t, c.Validate())
	require.Equal(t, "tun inbound mtu=1500 gateways=2 dns=1 routes=1 dns_to_gateway=true", c.DiagnosticSummary())
	require.True(t, proto.Equal(before, c))
	for _, test := range []struct {
		name string
		c    *Config
	}{
		{"nil", nil},
		{"small mtu", &Config{MTU: 1}},
		{"large mtu", &Config{MTU: 65536}},
		{"gateway", &Config{Gateway: []string{"private"}}},
		{"dns", &Config{DNS: []string{"private"}}},
		{"route", &Config{AutoSystemRoutingTable: []string{"fd00::1/129"}}},
		{"leak option", &Config{AutoSystemWfpBlockLeak: []string{"private"}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := test.c.Validate()
			require.Error(t, err)
			require.NotEmpty(t, test.c.DiagnosticSummary())
			require.NotContains(t, err.Error()+test.c.DiagnosticSummary(), "private")
		})
	}
}
