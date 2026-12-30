package conf_test

import (
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	. "github.com/xtls/xray-core/infra/conf"
	"github.com/xtls/xray-core/proxy/socks"
)

func TestSocksInboundConfig(t *testing.T) {
	creator := func() Buildable {
		return new(SocksServerConfig)
	}

	runMultiTestCase(t, []TestCase{
		{
			Input: `{
				"auth": "password",
				"accounts": [
					{
						"user": "my-username",
						"pass": "my-password"
					}
				],
				"udp": false,
				"ip": "127.0.0.1",
				"userLevel": 1
			}`,
			Parser: loadJSON(creator),
			Output: &socks.ServerConfig{
				AuthType: socks.AuthType_PASSWORD,
				Accounts: map[string]string{
					"my-username": "my-password",
				},
				UdpEnabled: false,
				Address: &net.IPOrDomain{
					Address: &net.IPOrDomain_Ip{
						Ip: []byte{127, 0, 0, 1},
					},
				},
				UserLevel: 1,
			},
		},
	})
}

func TestSocksOutboundConfig(t *testing.T) {
	creator := func() Buildable {
		return new(SocksClientConfig)
	}

	runMultiTestCase(t, []TestCase{
		{
			Input: `{
				"servers": [{
					"address": "127.0.0.1",
					"port": 1234,
					"users": [
						{"user": "test user", "pass": "test pass", "email": "test@email.com"}
					]
				}]
			}`,
			Parser: loadJSON(creator),
			Output: &socks.ClientConfig{
				Server: &protocol.ServerEndpoint{
					Address: &net.IPOrDomain{
						Address: &net.IPOrDomain_Ip{
							Ip: []byte{127, 0, 0, 1},
						},
					},
					Port: 1234,
					User: &protocol.User{
						Email: "test@email.com",
						Account: serial.ToTypedMessage(&socks.Account{
							Username: "test user",
							Password: "test pass",
						}),
					},
				},
			},
		},
		{
			Input: `{
				"address": "127.0.0.1",
				"port": 1234,
				"user": "test user",
				"pass": "test pass",
				"email": "test@email.com"
			}`,
			Parser: loadJSON(creator),
			Output: &socks.ClientConfig{
				Server: &protocol.ServerEndpoint{
					Address: &net.IPOrDomain{
						Address: &net.IPOrDomain_Ip{
							Ip: []byte{127, 0, 0, 1},
						},
					},
					Port: 1234,
					User: &protocol.User{
						Email: "test@email.com",
						Account: serial.ToTypedMessage(&socks.Account{
							Username: "test user",
							Password: "test pass",
						}),
					},
				},
			},
		},
	})
}

func TestSocksUDPAssociateIgnoresNonIP(t *testing.T) {
	parser := loadJSON(func() Buildable { return new(SocksServerConfig) })
	for _, tc := range []struct {
		name string
		raw  string
		ip   net.IP
	}{
		{name: "empty", raw: `{"udp":true,"ip":""}`},
		{name: "domain", raw: `{"udp":true,"ip":"example.com"}`},
		{name: "omitted", raw: `{"udp":true}`},
		{name: "ipv4", raw: `{"udp":true,"ip":"127.0.0.1"}`, ip: net.IP{127, 0, 0, 1}},
		{name: "ipv6", raw: `{"udp":true,"ip":"::1"}`, ip: net.ParseIP("::1")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg, err := parser(tc.raw)
			if err != nil {
				t.Fatal(err)
			}
			cfg, ok := msg.(*socks.ServerConfig)
			if !ok || cfg == nil || !cfg.UdpEnabled {
				t.Fatalf("config %#v", msg)
			}
			if tc.ip == nil {
				if cfg.Address != nil {
					t.Fatalf("address %v", cfg.Address)
				}
				return
			}
			if cfg.Address == nil {
				t.Fatal("missing address")
			}
			got := cfg.Address.AsAddress()
			if got == nil || !got.Family().IsIP() || !got.IP().Equal(tc.ip) {
				t.Fatalf("address %v", got)
			}
		})
	}
}
