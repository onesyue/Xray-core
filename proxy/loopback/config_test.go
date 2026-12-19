package loopback

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/common/geodata"
	"google.golang.org/protobuf/proto"
)

func TestInvalidSniffingConfig(t *testing.T) {
	badPrefix := &geodata.IPRule{Value: &geodata.IPRule_Custom{
		Custom: &geodata.CIDRRule{Cidr: &geodata.CIDR{Ip: []byte{10, 0, 0, 0}, Prefix: 33}},
	}}
	for _, test := range []struct {
		name string
		s    *proxyman.SniffingConfig
	}{
		{"domain", &proxyman.SniffingConfig{DomainsExcluded: []*geodata.DomainRule{nil}}},
		{"ip", &proxyman.SniffingConfig{IpsExcluded: []*geodata.IPRule{nil}}},
		{"prefix", &proxyman.SniffingConfig{IpsExcluded: []*geodata.IPRule{badPrefix}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := &Config{Sniffing: test.s}
			require.NoError(t, c.Validate())
			test.s.Enabled = true
			err := new(Loopback).init(c, &recordingDispatcher{})
			require.Error(t, err)
		})
	}
}

func TestDiagnosticSummary(t *testing.T) {
	require.Equal(t, "loopback outbound config=nil", (*Config)(nil).DiagnosticSummary())
	require.Equal(t, "loopback handler=nil", (*Loopback)(nil).DiagnosticSummary())
	require.Equal(t, "loopback outbound tagged=false sniffing=false overrides=0 route_only=false", new(Config).DiagnosticSummary())

	c := &Config{
		InboundTag: "secret\nroute",
		Sniffing: &proxyman.SniffingConfig{
			Enabled: true, RouteOnly: true, DestinationOverride: []string{"http", "tls"},
		},
	}
	before := proto.Clone(c)
	require.Equal(t, "loopback outbound tagged=true sniffing=true overrides=2 route_only=true", c.DiagnosticSummary())
	require.True(t, proto.Equal(before, c))

	l := new(Loopback)
	require.NoError(t, l.init(c, &recordingDispatcher{}))
	require.Equal(t, "loopback handler tagged=true sniffing=true overrides=2 route_only=true", l.DiagnosticSummary())
	require.Equal(t, c.InboundTag, l.inboundTag)
	require.NoError(t, l.init(&Config{}, &recordingDispatcher{}))
	require.Equal(t, "loopback handler tagged=false sniffing=false overrides=0 route_only=false", l.DiagnosticSummary())
}
