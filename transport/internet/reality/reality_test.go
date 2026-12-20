package reality

import (
	"bytes"
	"crypto/ecdh"
	"crypto/rand"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	utls "github.com/refraction-networking/utls"
	xnet "github.com/xtls/xray-core/common/net"
)

func clientHelloFixture() *utls.PubClientHelloMsg {
	// A 32-byte legacy session ID followed by one cipher suite and null compression.
	raw := make([]byte, 71)
	raw[0], raw[4], raw[5], raw[38] = 1, 3, 3, 32
	raw = append(raw, 0, 2, 0x13, 1, 1, 0)
	raw[3] = byte(len(raw) - 4)
	return &utls.PubClientHelloMsg{Raw: raw, Random: make([]byte, 32)}
}

func TestClientHelloSessionID(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*utls.PubClientHelloMsg)
	}{
		{"wrong message", func(h *utls.PubClientHelloMsg) { h.Raw[0] = 2 }},
		{"inconsistent size", func(h *utls.PubClientHelloMsg) { h.Raw[1] = 1 }},
		{"missing session ID", func(h *utls.PubClientHelloMsg) { h.Raw[38] = 0 }},
		{"short session ID", func(h *utls.PubClientHelloMsg) { h.Raw[38] = 31 }},
		{"long session ID", func(h *utls.PubClientHelloMsg) { h.Raw[38] = 33 }},
		{"short random", func(h *utls.PubClientHelloMsg) { h.Random = h.Random[:31] }},
		{"long random", func(h *utls.PubClientHelloMsg) { h.Random = append(h.Random, 0) }},
		{"different random", func(h *utls.PubClientHelloMsg) { h.Random[0]++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := clientHelloFixture()
			tc.edit(h)
			if id, err := clientHelloSessionID(h); err == nil || id != nil {
				t.Fatal("invalid ClientHello exposed a writable session ID")
			}
		})
	}
	if id, err := clientHelloSessionID(nil); err == nil || id != nil {
		t.Fatal("accepted missing ClientHello")
	}
	h := clientHelloFixture()
	for i := 0; i < 71; i++ {
		short := *h
		short.Raw = h.Raw[:i]
		if _, err := clientHelloSessionID(&short); err == nil {
			t.Fatalf("accepted %d-byte prefix", i)
		}
	}
	id, err := clientHelloSessionID(h)
	if err != nil || len(id) != 32 {
		t.Fatalf("got %d-byte ID, err %v", len(id), err)
	}
	want := bytes.Clone(h.Raw)
	want[39], want[70] = 1, 2
	id[0], id[31] = 1, 2
	if !bytes.Equal(h.Raw, want) {
		t.Fatal("session ID does not address the expected bytes")
	}
}

func TestUClientRejectsFingerprintWithoutTLS13(t *testing.T) {
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	conn, peer := net.Pipe()
	t.Cleanup(func() {
		_ = conn.Close()
		_ = peer.Close()
	})
	deadline := time.Now().Add(3 * time.Second)
	if err := conn.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if err := peer.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	got, err := UClient(conn, &Config{
		ServerName:  "example.invalid",
		Fingerprint: "hellofirefox_55",
		PublicKey:   key.PublicKey().Bytes(),
	}, t.Context(), xnet.Destination{})
	if got != nil || err == nil || !strings.Contains(err.Error(), "does not support TLS 1.3") {
		t.Fatalf("expected unsupported fingerprint, got %v, %v", got, err)
	}
	if _, err := peer.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("expected connection to close before handshake, got %v", err)
	}
}

func FuzzClientHelloSessionID(f *testing.F) {
	h := clientHelloFixture()
	f.Add(h.Raw, h.Random)
	f.Add(h.Raw[:70], h.Random)
	f.Add([]byte{}, []byte{})
	f.Fuzz(func(t *testing.T, raw, random []byte) {
		id, err := clientHelloSessionID(&utls.PubClientHelloMsg{Raw: raw, Random: random})
		if err != nil {
			if id != nil {
				t.Fatal("failed validation exposed a writable slice")
			}
			return
		}
		if len(random) != 32 || len(raw) < 71 || len(id) != 32 || &id[0] != &raw[39] {
			t.Fatal("invalid session ID bounds")
		}
	})
}
