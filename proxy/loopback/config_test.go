package loopback

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/app/proxyman"
	"github.com/xtls/xray-core/common/geodata"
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
