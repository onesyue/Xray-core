package shadowsocks

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/proxy/shadowsocks/diagnostics"
)

func testUser(t *testing.T, typ CipherType) *protocol.MemoryUser {
	t.Helper()
	account, err := (&Account{CipherType: typ, Password: "synthetic"}).AsAccount()
	if err != nil {
		t.Fatal("synthetic account failed")
	}
	return &protocol.MemoryUser{Account: account}
}

func TestValidatorShortTCP(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  CipherType
		size int
	}{
		{"small", CipherType_AES_128_GCM, 34},
		{"large", CipherType_AES_256_GCM, 50},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := new(Validator)
			if err := v.Add(testUser(t, tc.typ)); err != nil {
				t.Fatal("add failed")
			}
			for n := 0; n < tc.size; n++ {
				u, _, _, _, err := v.Get(make([]byte, n), protocol.RequestCommandTCP)
				if err != ErrNotFound || u != nil {
					t.Fatalf("short header accepted at %d", n)
				}
			}
			if u, _, _, _, err := v.Get(make([]byte, tc.size), protocol.RequestCommand(0)); err != ErrNotFound || u != nil {
				t.Fatal("invalid command accepted")
			}
		})
	}
}

func TestShadowsocksDiagnostics(t *testing.T) {
	ctx, snapshot := WithDiagnostics(context.Background())
	d := diagnosticsFromContext(ctx)
	if diagnosticsFromContext(context.Background()) != nil {
		t.Fatal("enabled by default")
	}
	v := new(Validator)
	if err := v.Add(testUser(t, CipherType_AES_128_GCM)); err != nil {
		t.Fatal("add failed")
	}
	for _, p := range []*buf.Buffer{nil, buf.New(), buf.FromBytes([]byte{1}), buf.FromBytes(make([]byte, 64))} {
		if _, _, err := decodeUDPPacket(v, p, d); err == nil {
			t.Fatal("malformed packet accepted")
		}
		if p != nil {
			p.Release()
		}
	}
	if _, _, err := readTCPSession(v, bytes.NewReader(nil), d); err == nil {
		t.Fatal("missing header accepted")
	}
	if _, _, err := readTCPSession(v, bytes.NewReader(make([]byte, 50)), d); err == nil {
		t.Fatal("invalid header accepted")
	}
	if s := snapshot(); s.AuthRejected != 2 || s.AEADErrors != 2 || s.DecodeErrors != 4 || s.ReplayErrors != 0 || s.UDP.Failed != 0 {
		t.Fatalf("unexpected counters %+v", s)
	}
}

type shortPacketWriter struct{ calls int }

func (w *shortPacketWriter) Write(p []byte) (int, error) { w.calls++; return len(p) - 1, nil }

func TestUDPPayloadBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  CipherType
	}{
		{"chacha", CipherType_CHACHA20_POLY1305}, {"aead", CipherType_AES_128_GCM},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &protocol.RequestHeader{User: testUser(t, tc.typ), Address: net.DomainAddress("test.invalid"), Port: 7}
			v := new(Validator)
			if err := v.Add(req.User); err != nil {
				t.Fatal("add failed")
			}
			b, err := EncodeUDPPacket(req, nil)
			if err != nil {
				t.Fatal("could not encode address-only packet")
			}
			limit := int(b.Cap() - b.Len())
			_, payload, err := DecodeUDPPacket(v, b)
			if err != nil || !payload.IsEmpty() {
				t.Fatal("address-only packet lost")
			}
			b.Release()
			b, err = EncodeUDPPacket(req, make([]byte, limit))
			if err != nil || int(b.Len()) != buf.Size {
				t.Fatal("full packet lost")
			}
			b.Release()
			if b, err = EncodeUDPPacket(req, make([]byte, limit+1)); err != io.ErrShortBuffer || b != nil {
				t.Fatal("oversize packet silently truncated")
			}
			w := new(shortPacketWriter)
			writer := &UDPWriter{Writer: w, Request: req}
			mb := buf.MultiBuffer{buf.New(), buf.New()}
			if err := writer.WriteMultiBuffer(mb); !errors.Is(err, io.ErrShortWrite) || w.calls != 1 || mb[1] != nil {
				t.Fatal("incorrect handling of a short write")
			}
		})
	}
}

func TestResponseDiagnostics(t *testing.T) {
	ctx, snapshot := WithDiagnostics(context.Background())
	user := testUser(t, CipherType_AES_128_GCM)
	for _, d := range []*diagnostics.Counters{diagnosticsFromContext(ctx), nil} {
		r, err := readTCPResponse(user, bytes.NewReader(make([]byte, 64)), d)
		if err != nil {
			t.Fatal("response reader setup failed")
		}
		mb, err := r.ReadMultiBuffer()
		buf.ReleaseMulti(mb)
		if err == nil {
			t.Fatal("bad response accepted")
		}
	}
	if s := snapshot(); s.AEADErrors != 1 {
		t.Fatalf("unexpected counters %+v", s)
	}
}
