package loopback

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/common/geodata"
	"google.golang.org/protobuf/proto"
)

func TestConfigDiagnostics(t *testing.T) {
	require.NoError(t, new(Config).Validate())
	require.Error(t, (*Config)(nil).Validate())
	require.NotEmpty(t, (*Config)(nil).DiagnosticSummary())
	c := &Config{
		InboundTag: "private",
		Sniffing: &proxyman.SniffingConfig{
			Enabled: true, RouteOnly: true, DestinationOverride: []string{"http", "tls"},
			DomainsExcluded: []*geodata.DomainRule{{Value: &geodata.DomainRule_Geosite{
				Geosite: &geodata.GeoSiteRule{File: "private.dat", Code: "private"},
			}}},
		},
	}
	before := proto.Clone(c)
	require.NoError(t, c.Validate())
	require.Equal(t, "loopback outbound tagged=true sniffing=true overrides=2 route_only=true", c.DiagnosticSummary())
	require.True(t, proto.Equal(before, c))
}

func TestInvalidSniffingConfig(t *testing.T) {
	badPrefix := &geodata.IPRule{Value: &geodata.IPRule_Custom{
		Custom: &geodata.CIDRRule{Cidr: &geodata.CIDR{Ip: []byte{10, 0, 0, 0}, Prefix: 33}},
	}}
	for _, test := range []struct {
		name string
		s    *proxyman.SniffingConfig
	}{
		{"override", &proxyman.SniffingConfig{DestinationOverride: []string{"private"}}},
		{"domain", &proxyman.SniffingConfig{DomainsExcluded: []*geodata.DomainRule{nil}}},
		{"ip", &proxyman.SniffingConfig{IpsExcluded: []*geodata.IPRule{nil}}},
		{"prefix", &proxyman.SniffingConfig{IpsExcluded: []*geodata.IPRule{badPrefix}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := &Config{Sniffing: test.s}
			require.NoError(t, c.Validate())
			test.s.Enabled = true
			err := c.Validate()
			require.Error(t, err)
			require.NotContains(t, err.Error()+c.DiagnosticSummary(), "private")
		})
	}
}
