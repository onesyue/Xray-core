package encoding

import (
	"bytes"
	"io"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/uuid"
	"github.com/xtls/xray-core/proxy/vless"
)

func TestRequestHandshakeStats(t *testing.T) {
	var validator vless.MemoryValidator
	if validator.Add(&protocol.MemoryUser{Account: &vless.MemoryAccount{ID: protocol.NewID(uuid.UUID{1})}}) != nil {
		t.Fatal("could not prepare validator")
	}
	valid := make([]byte, 19)
	valid[1], valid[18] = 1, byte(protocol.RequestCommandMux)
	unknown := make([]byte, 18)
	for _, tc := range []struct {
		name     string
		data     []byte
		fallback bool
		want     HandshakeStats
	}{
		{"empty", nil, true, HandshakeStats{Failures: 1, Fallbacks: 1}},
		{"short", valid[:16], true, HandshakeStats{Failures: 1, Fallbacks: 1}},
		{"truncated", valid[:16], false, HandshakeStats{Failures: 1}},
		{"version", bytes.Repeat([]byte{1}, 18), true, HandshakeStats{Failures: 1, Fallbacks: 1}},
		{"unknown", unknown, false, HandshakeStats{Failures: 1, AuthRejections: 1}},
		{"unknownWithFallback", unknown, true, HandshakeStats{Failures: 1, AuthRejections: 1, Fallbacks: 1}},
		{"missingCommand", valid[:18], true, HandshakeStats{Failures: 1}},
		{"valid", valid, true, HandshakeStats{}},
		{"validWithoutFallback", valid, false, HandshakeStats{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := buf.FromBytes(bytes.Clone(tc.data))
			before := ReadHandshakeStats()
			_, req, _, fallback, err := DecodeRequestHeader(tc.fallback, first, first, &validator)
			after := ReadHandshakeStats()
			delta := HandshakeStats{
				Failures:       after.Failures - before.Failures,
				AuthRejections: after.AuthRejections - before.AuthRejections,
				Fallbacks:      after.Fallbacks - before.Fallbacks,
			}
			if delta != tc.want || (err != nil) != (tc.want.Failures != 0) || (req == nil) != (err != nil) || fallback != (tc.want.Fallbacks != 0) {
				t.Fatalf("unexpected request result or counters %+v", delta)
			}
			if fallback && !bytes.Equal(first.Bytes(), tc.data) {
				t.Fatal("fallback input was consumed")
			}
		})
	}
	first := buf.FromBytes(valid[:17])
	before := ReadHandshakeStats()
	reader := io.MultiReader(first, bytes.NewReader(valid[17:]))
	_, req, _, fallback, err := DecodeRequestHeader(true, first, reader, &validator)
	if err != nil || fallback || req == nil || ReadHandshakeStats() != before {
		t.Fatal("split header with a complete user ID was rejected")
	}
}

func TestRequestHandshakeStatsConcurrent(t *testing.T) {
	var validator vless.MemoryValidator
	const n = 64
	var wg sync.WaitGroup
	before := ReadHandshakeStats()
	for range n {
		wg.Go(func() {
			first := buf.FromBytes(make([]byte, 18))
			_, _, _, _, _ = DecodeRequestHeader(true, first, first, &validator)
			_ = ReadHandshakeStats()
		})
	}
	wg.Wait()
	after := ReadHandshakeStats()
	if after.Failures-before.Failures != n || after.AuthRejections-before.AuthRejections != n || after.Fallbacks-before.Fallbacks != n {
		t.Fatal("lost handshake events")
	}
}
