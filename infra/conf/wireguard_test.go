package conf_test

import (
	"encoding/base64"
	"encoding/json"
	"testing"

	. "github.com/xtls/xray-core/infra/conf"
)

func TestWireGuardMalformedRemoteDNSNoPanic(t *testing.T) {
	key := base64.StdEncoding.EncodeToString(make([]byte, 32))

	bad := &WireGuardConfig{
		IsClient:  true,
		SecretKey: key,
		DNS:       []string{"not-an-ip"},
	}
	if _, err := bad.Build(); err == nil {
		t.Fatal("expected error for invalid WireGuard remoteDNS")
	}

	good := &WireGuardConfig{
		IsClient:  true,
		SecretKey: key,
		DNS:       []string{"1.1.1.1", "2606:4700:4700::1111"},
	}
	if _, err := good.Build(); err != nil {
		t.Fatalf("valid WireGuard remoteDNS failed: %v", err)
	}
}

func TestMalformedOutboundAndXDNSConfigNoPanic(t *testing.T) {
	t.Run("XDNS rejects brutal congestion", func(t *testing.T) {
		var xdnsCfg XDNS
		raw := `{
			"domains": [{"names": ["example.com"]}],
			"resolvers": [{"addrs": ["1.1.1.1:53"], "quicConfig": {"congestion": "brutal"}}]
		}`
		if err := json.Unmarshal([]byte(raw), &xdnsCfg); err != nil {
			t.Fatalf("unmarshal XDNS: %v", err)
		}
		if _, err := xdnsCfg.Build(); err == nil {
			t.Fatal("expected error for XDNS brutal congestion")
		}
	})

	t.Run("HTTP client null or missing address", func(t *testing.T) {
		for _, raw := range []string{`{"servers":[null]}`, `{"servers":[{"port":8080}]}`} {
			var cfg HTTPClientConfig
			if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
				t.Fatalf("unmarshal %s: %v", raw, err)
			}
			if _, err := cfg.Build(); err == nil {
				t.Fatalf("expected error for HTTP config %s", raw)
			}
		}
	})

	t.Run("SOCKS client null or missing address", func(t *testing.T) {
		for _, raw := range []string{`{"servers":[null]}`, `{"servers":[{"port":1080}]}`} {
			var cfg SocksClientConfig
			if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
				t.Fatalf("unmarshal %s: %v", raw, err)
			}
			if _, err := cfg.Build(); err == nil {
				t.Fatalf("expected error for SOCKS config %s", raw)
			}
		}
	})

	t.Run("Trojan client null server", func(t *testing.T) {
		var cfg TrojanClientConfig
		if err := json.Unmarshal([]byte(`{"servers":[null]}`), &cfg); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if _, err := cfg.Build(); err == nil {
			t.Fatal("expected error for Trojan servers: [null]")
		}
	})

	t.Run("VMess outbound null vnext", func(t *testing.T) {
		var cfg VMessOutboundConfig
		if err := json.Unmarshal([]byte(`{"vnext":[null]}`), &cfg); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if _, err := cfg.Build(); err == nil {
			t.Fatal("expected error for VMess vnext: [null]")
		}
	})
}
