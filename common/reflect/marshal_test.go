package reflect_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"

	cnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	. "github.com/xtls/xray-core/common/reflect"
	cserial "github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/infra/conf"
	iserial "github.com/xtls/xray-core/infra/conf/serial"
	"github.com/xtls/xray-core/proxy/shadowsocks"
)

func TestMashalAccount(t *testing.T) {
	account := &shadowsocks.Account{
		Password:   "shadowsocks-password",
		CipherType: shadowsocks.CipherType_CHACHA20_POLY1305,
	}

	user := &protocol.User{
		Level:   0,
		Email:   "love@v2ray.com",
		Account: cserial.ToTypedMessage(account),
	}

	j, ok := MarshalToJson(user, false)
	if !ok || strings.Contains(j, "_TypedMessage_") {
		t.Error("marshal account failed")
	}

	kws := []string{"CHACHA20_POLY1305", "cipherType", "shadowsocks-password"}
	for _, kw := range kws {
		if !strings.Contains(j, kw) {
			t.Error("marshal account failed")
		}
	}
	// t.Log(j)
}

func TestMashalStruct(t *testing.T) {
	type Foo = struct {
		N   int                             `json:"n"`
		Np  *int                            `json:"np"`
		S   string                          `json:"s"`
		Arr *[]map[string]map[string]string `json:"arr"`
	}

	n := 1
	np := &n
	arr := make([]map[string]map[string]string, 0)
	m1 := make(map[string]map[string]string, 0)
	m2 := make(map[string]string, 0)
	m2["hello"] = "world"
	m1["foo"] = m2

	arr = append(arr, m1)

	f1 := Foo{
		N:   n,
		Np:  np,
		S:   "hello",
		Arr: &arr,
	}

	s, ok1 := MarshalToJson(f1, true)
	sp, ok2 := MarshalToJson(&f1, true)

	if !ok1 || !ok2 || s != sp {
		t.Error("marshal failed")
	}

	f2 := Foo{}
	if json.Unmarshal([]byte(s), &f2) != nil {
		t.Error("json unmarshal failed")
	}

	v := (*f2.Arr)[0]["foo"]["hello"]

	if f1.N != f2.N || *f1.Np != *f2.Np || f1.S != f2.S || v != "world" {
		t.Error("f1 not equal to f2")
	}
}

func TestMarshalConfigJson(t *testing.T) {
	buf := bytes.NewBufferString(getConfig())
	config, err := iserial.DecodeJSONConfig(buf)
	if err != nil {
		t.Error("decode JSON config failed")
	}

	bc, err := config.Build()
	if err != nil {
		t.Error("build core config failed")
	}

	tmsg := cserial.ToTypedMessage(bc)
	tc, ok := MarshalToJson(tmsg, true)
	if !ok {
		t.Error("marshal config failed")
	}

	// t.Log(tc)

	keywords := []string{
		"4784f9b8-a879-4fec-9718-ebddefa47750",
		"bing.com",
		"inboundTag",
		"level",
		"stats",
		"userDownlink",
		"userUplink",
		"system",
		"inboundDownlink",
		"outboundUplink",
		"XHTTP_IN",
		"\"host\": \"bing.com\"",
		"scMaxEachPostBytes",
		"\"from\": 100",
		"\"to\": 1000",
		"\"from\": 1000000",
		"\"to\": 1000000",
	}
	for _, kw := range keywords {
		if !strings.Contains(tc, kw) {
			t.Log("config.json:", tc)
			t.Error("keyword not found:", kw)
			break
		}
	}
}

func getConfig() string {
	return `{
  "log": {
    "loglevel": "debug"
  },
  "stats": {},
  "policy": {
    "levels": {
      "0": {
        "statsUserUplink": true,
        "statsUserDownlink": true
      }
    },
    "system": {
      "statsInboundUplink": true,
      "statsInboundDownlink": true,
      "statsOutboundUplink": true,
      "statsOutboundDownlink": true
    }
  },
  "inbounds": [
    {
      "tag": "agentin",
      "protocol": "http",
      "port": 18080,
      "listen": "127.0.0.1",
      "settings": {}
    },
    {
      "listen": "127.0.0.1",
      "port": 10085,
      "protocol": "dokodemo-door",
      "settings": {
        "address": "127.0.0.1"
      },
      "tag": "api-in"
    }
  ],
  "api": {
    "tag": "api",
    "services": [
      "HandlerService",
      "StatsService"
    ]
  },
  "routing": {
    "rules": [
      {
        "inboundTag": [
          "api-in"
        ],
        "outboundTag": "api"
      }
    ],
    "domainStrategy": "AsIs"
  },
  "outbounds": [
    {
      "protocol": "vless",
      "settings": {
        "vnext": [
          {
            "address": "1.2.3.4",
            "port": 1234,
            "users": [
              {
                "id": "4784f9b8-a879-4fec-9718-ebddefa47750",
                "encryption": "none"
              }
            ]
          }
        ]
      },
      "tag": "XHTTP_IN",
      "streamSettings": {
        "network": "xhttp",
		"security": "tls",
        "xhttpSettings": {
          "host": "bing.com",
          "path": "/xhttp_client_upload",
          "mode": "auto",
          "extra": {
            "noSSEHeader": false,
            "scMaxEachPostBytes": 1000000,
            "scMaxBufferedPosts": 30,
            "xPaddingBytes": "100-1000"
          }
        },
        "sockopt": {
          "tcpFastOpen": true,
          "acceptProxyProtocol": false,
          "tcpcongestion": "bbr",
          "tcpMptcp": true
        }
      },
      "sniffing": {
        "enabled": true,
        "destOverride": [
          "http",
          "tls",
          "quic"
        ],
        "metadataOnly": false,
        "routeOnly": true
      }
    }
  ]
}`
}

func TestMarshalArrayField(t *testing.T) {
	value := struct {
		Items [2]int `json:"items"`
		Empty [2]int `json:"empty,omitempty"`
	}{Items: [2]int{1, 2}}
	got, ok := MarshalToJson(value, false)
	if !ok || !strings.Contains(got, `"items"`) || strings.Contains(got, `"empty"`) {
		t.Fatalf("array fields encoded as %q, ok = %v", got, ok)
	}
}

func TestMarshalErrors(t *testing.T) {
	for _, tc := range []struct {
		input any
		want  error
	}{
		{nil, ErrNilInput},
		{(*cserial.TypedMessage)(nil), ErrNilInput},
		{(*conf.PortList)(nil), ErrNilInput},
		{&cserial.TypedMessage{}, ErrInvalidTypedMessage},
		{&cserial.TypedMessage{Type: "unknown.Message"}, ErrInvalidTypedMessage},
		{&cserial.TypedMessage{Type: "xray.common.serial.TypedMessage", Value: []byte{0xff}}, ErrInvalidTypedMessage},
		{make(chan int), ErrUnsupportedType},
		{complex(1, 2), ErrUnsupportedType},
		{map[float64]int{math.NaN(): 1}, ErrInvalidValue},
		{math.Inf(1), ErrInvalidValue},
		{json.RawMessage("secret"), ErrJSONEncoding},
		{&cnet.IPOrDomain{}, ErrInvalidValue},
		{&cnet.IPOrDomain{Address: (*cnet.IPOrDomain_Domain)(nil)}, ErrInvalidValue},
		{&cnet.IPOrDomain{Address: &cnet.IPOrDomain_Ip{Ip: []byte{1}}}, ErrInvalidValue},
		{&cnet.PortList{Range: []*cnet.PortRange{nil}}, ErrInvalidValue},
	} {
		if got, err := MarshalToJsonWithError(tc.input, true); got != "" || !errors.Is(err, tc.want) {
			t.Errorf("%T returned %q, %v, want %v", tc.input, got, err, tc.want)
		}
		if got, ok := MarshalToJson(tc.input, true); got != "" || ok {
			t.Errorf("legacy marshal accepted %T", tc.input)
		}
	}
}

func TestMarshalNestedDiagnostics(t *testing.T) {
	bad := []*cserial.TypedMessage{{Type: "unknown.Message"}}
	if got, err := MarshalToJsonWithError(bad, false); got != "" || !errors.Is(err, ErrInvalidTypedMessage) {
		t.Fatalf("nested message returned %q, %v", got, err)
	}
	if got, ok := MarshalToJson(bad, false); !ok || got != "[\n    null\n]\n" {
		t.Fatalf("legacy fallback changed: %q, %v", got, ok)
	}
	if _, err := MarshalToJsonWithError(map[string]any{"fn": func() {}}, false); !errors.Is(err, ErrUnsupportedType) {
		t.Fatalf("nested function returned %v", err)
	}

	msg := cserial.ToTypedMessage(&protocol.User{})
	for _, insert := range []bool{false, true} {
		want, ok := MarshalToJson(msg, insert)
		got, err := MarshalToJsonWithError(msg, insert)
		if !ok || err != nil || got != want || strings.Contains(got, "_TypedMessage_") != insert {
			t.Fatalf("default message returned %q, %v", got, err)
		}
	}
}

func TestMarshalCyclesAndSharedValues(t *testing.T) {
	type node struct{ Next *node }
	ptr := &node{}
	ptr.Next = ptr
	m := map[string]any{}
	m["self"] = m
	s := make([]any, 1)
	s[0] = s
	for _, input := range []any{ptr, m, s} {
		if _, err := MarshalToJsonWithError(input, false); !errors.Is(err, ErrCyclicValue) {
			t.Errorf("cycle in %T returned %v", input, err)
		}
		if _, ok := MarshalToJson(input, false); ok {
			t.Errorf("legacy marshal accepted a cycle in %T", input)
		}
	}
	shared := &node{}
	s[0] = s[:0]
	if _, err := MarshalToJsonWithError([]any{shared, shared, s}, false); err != nil {
		t.Errorf("shared non-cyclic input: %v", err)
	}
}
