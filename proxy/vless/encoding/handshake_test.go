package encoding

import (
	"bytes"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/uuid"
	"github.com/xtls/xray-core/proxy/vless"
)

func TestDecodeRequestHeaderOutcomes(t *testing.T) {
	var validator vless.MemoryValidator
	if validator.Add(&protocol.MemoryUser{Account: &vless.MemoryAccount{ID: protocol.NewID(uuid.UUID{1})}}) != nil {
		t.Fatal("could not prepare validator")
	}
	valid := make([]byte, 19)
	valid[1], valid[18] = 1, byte(protocol.RequestCommandMux)
	unknown := make([]byte, 18)
	for _, tc := range []struct {
		name         string
		data         []byte
		isfb         bool
		wantErr      bool
		wantFallback bool
		wantUnknown  bool
	}{
		{"empty", nil, true, true, true, false},
		{"short", valid[:16], true, true, true, false},
		{"truncated", valid[:16], false, true, false, false},
		{"version", bytes.Repeat([]byte{1}, 18), true, true, true, false},
		{"unknown", unknown, false, true, false, true},
		{"unknownWithFallback", unknown, true, true, true, true},
		{"missingCommand", valid[:18], true, true, false, false},
		{"valid", valid, true, false, false, false},
		{"validWithoutFallback", valid, false, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := buf.FromBytes(bytes.Clone(tc.data))
			_, req, _, fallback, err := DecodeRequestHeader(tc.isfb, first, first, &validator)
			if (err != nil) != tc.wantErr || (req == nil) != tc.wantErr || fallback != tc.wantFallback {
				t.Fatalf("unexpected request result: err=%v fallback=%t req=%v", err, fallback, req)
			}
			if tc.wantUnknown && !strings.Contains(err.Error(), "invalid request user id: ") {
				t.Fatalf("expected English unknown-user reason phrase, got %q", err.Error())
			}
			if fallback && !bytes.Equal(first.Bytes(), tc.data) {
				t.Fatal("fallback input was consumed")
			}
		})
	}
	first := buf.FromBytes(valid[:17])
	reader := io.MultiReader(first, bytes.NewReader(valid[17:]))
	_, req, _, fallback, err := DecodeRequestHeader(true, first, reader, &validator)
	if err != nil || fallback || req == nil {
		t.Fatal("split header with a complete user ID was rejected")
	}
}

func TestDecodeRequestHeaderConcurrent(t *testing.T) {
	var validator vless.MemoryValidator
	const n = 64
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			first := buf.FromBytes(make([]byte, 18))
			_, _, _, fallback, err := DecodeRequestHeader(true, first, first, &validator)
			if err == nil || !fallback {
				t.Error("expected unknown user fallback rejection")
			}
		})
	}
	wg.Wait()
}
