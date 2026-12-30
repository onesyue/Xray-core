package conf_test

import (
	"encoding/base64"
	"encoding/json"
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	. "github.com/xtls/xray-core/infra/conf"
	"github.com/xtls/xray-core/proxy/vless"
	"github.com/xtls/xray-core/proxy/vless/inbound"
	"github.com/xtls/xray-core/proxy/vless/outbound"
)

func TestVLessOutbound(t *testing.T) {
	creator := func() Buildable {
		return new(VLessOutboundConfig)
	}

	runMultiTestCase(t, []TestCase{
		{
			Input: `{
				"vnext": [{
					"address": "example.com",
					"port": 443,
					"users": [
						{
							"id": "27848739-7e62-4138-9fd3-098a63964b6b",
							"flow": "xtls-rprx-vision-udp443",
							"encryption": "none",
							"level": 0
						}
					]
				}]
			}`,
			Parser: loadJSON(creator),
			Output: &outbound.Config{
				Vnext: &protocol.ServerEndpoint{
					Address: &net.IPOrDomain{
						Address: &net.IPOrDomain_Domain{
							Domain: "example.com",
						},
					},
					Port: 443,
					User: &protocol.User{
						Account: serial.ToTypedMessage(&vless.Account{
							Id:         "27848739-7e62-4138-9fd3-098a63964b6b",
							Flow:       "xtls-rprx-vision-udp443",
							Encryption: "none",
						}),
						Level: 0,
					},
				},
			},
		},
		{
			Input: `{
				"address": "example.com",
				"port": 443,
				"id": "27848739-7e62-4138-9fd3-098a63964b6b",
				"flow": "xtls-rprx-vision-udp443",
				"encryption": "none",
				"level": 0
			}`,
			Parser: loadJSON(creator),
			Output: &outbound.Config{
				Vnext: &protocol.ServerEndpoint{
					Address: &net.IPOrDomain{
						Address: &net.IPOrDomain_Domain{
							Domain: "example.com",
						},
					},
					Port: 443,
					User: &protocol.User{
						Account: serial.ToTypedMessage(&vless.Account{
							Id:         "27848739-7e62-4138-9fd3-098a63964b6b",
							Flow:       "xtls-rprx-vision-udp443",
							Encryption: "none",
						}),
						Level: 0,
					},
				},
			},
		},
	})
}

func TestVLessInbound(t *testing.T) {
	creator := func() Buildable {
		return new(VLessInboundConfig)
	}

	runMultiTestCase(t, []TestCase{
		{
			Input: `{
				"clients": [
					{
						"id": "27848739-7e62-4138-9fd3-098a63964b6b",
						"flow": "xtls-rprx-vision",
						"level": 0,
						"email": "love@example.com"
					}
				],
				"decryption": "none",
				"fallbacks": [
					{
						"dest": 80
					},
					{
						"alpn": "h2",
						"dest": "@/dev/shm/domain.socket",
						"xver": 2
					},
					{
						"path": "/innerws",
						"dest": "serve-ws-none"
					}
				]
			}`,
			Parser: loadJSON(creator),
			Output: &inbound.Config{
				Users: []*protocol.User{
					{
						Account: serial.ToTypedMessage(&vless.Account{
							Id:   "27848739-7e62-4138-9fd3-098a63964b6b",
							Flow: "xtls-rprx-vision",
						}),
						Level: 0,
						Email: "love@example.com",
					},
				},
				Decryption: "none",
				Fallbacks: []*inbound.Fallback{
					{
						Alpn: "",
						Path: "",
						Type: "tcp",
						Dest: "localhost:80",
						Xver: 0,
					},
					{
						Alpn: "h2",
						Path: "",
						Type: "unix",
						Dest: "@/dev/shm/domain.socket",
						Xver: 2,
					},
					{
						Alpn: "",
						Path: "/innerws",
						Type: "serve",
						Dest: "serve-ws-none",
						Xver: 0,
					},
				},
			},
		},
	})
}

func TestVLessMalformedEncryptionNoPanic(t *testing.T) {
	validKey32 := base64.RawURLEncoding.EncodeToString(make([]byte, 32))

	badInboundDecryptions := []string{
		"",
		"mlkem768x25519plus.native.600s.short",
		"mlkem768x25519plus.native.600s.100-200-300",
		"mlkem768x25519plus.native.600s." + validKey32 + ".short",
		"mlkem768x25519plus.native.600s.not!valid!base64!segment!1234",
		"mlkem768x25519plus.badmode.600s." + validKey32,
		"mlkem768x25519plus.native.notanumber." + validKey32,
		"mlkem768x25519plus.native.10-bad." + validKey32,
	}
	for _, dec := range badInboundDecryptions {
		t.Run("inbound/"+dec, func(t *testing.T) {
			cfg := &VLessInboundConfig{Decryption: dec}
			if _, err := cfg.Build(); err == nil {
				t.Fatalf("expected error for malformed inbound decryption %q", dec)
			}
		})
	}

	// Valid inbound decryption with padding + 32-byte key must still succeed.
	validIn := &VLessInboundConfig{
		Decryption: "mlkem768x25519plus.xorpub.60-120s.100-200-300." + validKey32,
	}
	msg, err := validIn.Build()
	if err != nil {
		t.Fatalf("valid inbound decryption failed: %v", err)
	}
	inCfg := msg.(*inbound.Config)
	if inCfg.Decryption != validKey32 || inCfg.Padding != "100-200-300" || inCfg.XorMode != 1 || inCfg.SecondsFrom != 60 || inCfg.SecondsTo != 120 {
		t.Fatalf("unexpected parsed inbound decryption: key=%q padding=%q xor=%d sec=%d-%d",
			inCfg.Decryption, inCfg.Padding, inCfg.XorMode, inCfg.SecondsFrom, inCfg.SecondsTo)
	}

	badOutboundEncryptions := []string{
		"",
		"mlkem768x25519plus.native.1rtt.short",
		"mlkem768x25519plus.native.0rtt.100-200-300",
		"mlkem768x25519plus.native.1rtt." + validKey32 + ".short",
		"mlkem768x25519plus.native.1rtt.not!valid!base64!segment!1234",
		"mlkem768x25519plus.badmode.1rtt." + validKey32,
		"mlkem768x25519plus.native.2rtt." + validKey32,
	}
	for _, enc := range badOutboundEncryptions {
		t.Run("outbound/"+enc, func(t *testing.T) {
			raw, _ := json.Marshal(map[string]any{
				"address":    "example.com",
				"port":       443,
				"id":         "27848739-7e62-4138-9fd3-098a63964b6b",
				"encryption": enc,
			})
			cfg := new(VLessOutboundConfig)
			if err := json.Unmarshal(raw, cfg); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if _, err := cfg.Build(); err == nil {
				t.Fatalf("expected error for malformed outbound encryption %q", enc)
			}
		})
	}

	// Valid outbound encryption with padding + 32-byte key must still succeed.
	validOutJSON, _ := json.Marshal(map[string]any{
		"address":    "example.com",
		"port":       443,
		"id":         "27848739-7e62-4138-9fd3-098a63964b6b",
		"encryption": "mlkem768x25519plus.random.0rtt.100-200-300." + validKey32,
	})
	validOut := new(VLessOutboundConfig)
	if err := json.Unmarshal(validOutJSON, validOut); err != nil {
		t.Fatalf("unmarshal valid outbound: %v", err)
	}
	outMsg, err := validOut.Build()
	if err != nil {
		t.Fatalf("valid outbound encryption failed: %v", err)
	}
	outCfg := outMsg.(*outbound.Config)
	accInst, err := outCfg.Vnext.User.Account.GetInstance()
	if err != nil {
		t.Fatalf("GetInstance: %v", err)
	}
	acc := accInst.(*vless.Account)
	if acc.Encryption != validKey32 || acc.Padding != "100-200-300" || acc.XorMode != 2 || acc.Seconds != 1 {
		t.Fatalf("unexpected parsed outbound encryption: key=%q padding=%q xor=%d sec=%d",
			acc.Encryption, acc.Padding, acc.XorMode, acc.Seconds)
	}

	// Malformed vnext containing null entry must return error instead of panicking.
	nullVnext := new(VLessOutboundConfig)
	if err := json.Unmarshal([]byte(`{"vnext":[null]}`), nullVnext); err != nil {
		t.Fatalf("unmarshal null vnext: %v", err)
	}
	if _, err := nullVnext.Build(); err == nil {
		t.Fatal("expected error for vnext: [null]")
	}
}

func TestVLessEncryptionAltKeysMultiSegmentAndFallbacks(t *testing.T) {
	key32 := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	key64 := base64.RawURLEncoding.EncodeToString(make([]byte, 64))
	key1184 := base64.RawURLEncoding.EncodeToString(make([]byte, 1184))
	key24 := base64.RawURLEncoding.EncodeToString(make([]byte, 24)) // >20 base64 chars, invalid decoded len

	t.Run("inbound native single seconds no padding 64B key", func(t *testing.T) {
		cfg := &VLessInboundConfig{
			Decryption: "mlkem768x25519plus.native.600s." + key64,
		}
		msg, err := cfg.Build()
		if err != nil {
			t.Fatalf("Build() failed: %v", err)
		}
		inCfg := msg.(*inbound.Config)
		if inCfg.Decryption != key64 || inCfg.Padding != "" || inCfg.XorMode != 0 || inCfg.SecondsFrom != 600 || inCfg.SecondsTo != 0 {
			t.Fatalf("unexpected inbound config: keyLen=%d padding=%q xor=%d sec=%d-%d",
				len(inCfg.Decryption), inCfg.Padding, inCfg.XorMode, inCfg.SecondsFrom, inCfg.SecondsTo)
		}
	})

	t.Run("inbound multi-segment padding and multi-key chain", func(t *testing.T) {
		cfg := &VLessInboundConfig{
			Decryption: "mlkem768x25519plus.random.10-30s.100-111-1111.75-0-111." + key32 + "." + key64,
		}
		msg, err := cfg.Build()
		if err != nil {
			t.Fatalf("Build() failed: %v", err)
		}
		inCfg := msg.(*inbound.Config)
		wantKey := key32 + "." + key64
		if inCfg.Decryption != wantKey || inCfg.Padding != "100-111-1111.75-0-111" || inCfg.XorMode != 2 || inCfg.SecondsFrom != 10 || inCfg.SecondsTo != 30 {
			t.Fatalf("unexpected multi-key inbound config: key=%q padding=%q xor=%d sec=%d-%d",
				inCfg.Decryption, inCfg.Padding, inCfg.XorMode, inCfg.SecondsFrom, inCfg.SecondsTo)
		}
	})

	t.Run("inbound rejects 1184B outbound key, 24B key, short segment list, wrong scheme, and fallbacks with decryption", func(t *testing.T) {
		for _, dec := range []string{
			"mlkem768x25519plus.native.600s",
			"aes-128-gcm.native.600s." + key32,
			"mlkem768x25519plus.native.600s." + key1184,
			"mlkem768x25519plus.native.600s." + key24,
			"mlkem768x25519plus.native.600s." + key32 + "." + key24,
		} {
			if _, err := (&VLessInboundConfig{Decryption: dec}).Build(); err == nil {
				t.Fatalf("expected inbound Build error for %q", dec)
			}
		}
		withFallbacks := &VLessInboundConfig{
			Decryption: "mlkem768x25519plus.native.600s." + key32,
			Fallbacks:  []*VLessInboundFallback{{Dest: json.RawMessage(`"127.0.0.1:80"`)}},
		}
		if _, err := withFallbacks.Build(); err == nil {
			t.Fatal("expected error when fallbacks are combined with non-none decryption")
		}
	})

	t.Run("outbound native 1rtt 1184B alt key and multi-key chain", func(t *testing.T) {
		raw, _ := json.Marshal(map[string]any{
			"address":    "example.com",
			"port":       443,
			"id":         "27848739-7e62-4138-9fd3-098a63964b6b",
			"encryption": "mlkem768x25519plus.native.1rtt." + key32 + "." + key1184,
		})
		cfg := new(VLessOutboundConfig)
		if err := json.Unmarshal(raw, cfg); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		msg, err := cfg.Build()
		if err != nil {
			t.Fatalf("Build() failed: %v", err)
		}
		outCfg := msg.(*outbound.Config)
		accInst, err := outCfg.Vnext.User.Account.GetInstance()
		if err != nil {
			t.Fatalf("GetInstance: %v", err)
		}
		acc := accInst.(*vless.Account)
		wantKey := key32 + "." + key1184
		if acc.Encryption != wantKey || acc.Padding != "" || acc.XorMode != 0 || acc.Seconds != 0 {
			t.Fatalf("unexpected outbound config: keyLen=%d padding=%q xor=%d sec=%d",
				len(acc.Encryption), acc.Padding, acc.XorMode, acc.Seconds)
		}
	})

	t.Run("outbound rejects 64B inbound key, 24B key, short segment list, and wrong scheme", func(t *testing.T) {
		for _, enc := range []string{
			"mlkem768x25519plus.native.1rtt",
			"aes-128-gcm.native.1rtt." + key32,
			"mlkem768x25519plus.native.1rtt." + key64,
			"mlkem768x25519plus.native.1rtt." + key24,
			"mlkem768x25519plus.native.1rtt." + key32 + "." + key64,
		} {
			raw, _ := json.Marshal(map[string]any{
				"address":    "example.com",
				"port":       443,
				"id":         "27848739-7e62-4138-9fd3-098a63964b6b",
				"encryption": enc,
			})
			cfg := new(VLessOutboundConfig)
			if err := json.Unmarshal(raw, cfg); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if _, err := cfg.Build(); err == nil {
				t.Fatalf("expected outbound Build error for %q", enc)
			}
		}
	})
}
