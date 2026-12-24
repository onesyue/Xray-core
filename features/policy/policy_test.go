package policy

import (
	"context"
	"math"
	"testing"

	"github.com/xtls/xray-core/common/platform"
)

func TestBufferPolicyContext(t *testing.T) {
	var missing context.Context
	if got := BufferPolicyFromContext(missing); got != SessionDefault().Buffer {
		t.Fatalf("default buffer = %v", got)
	}
	for _, size := range []int32{math.MinInt32, -2, -1, 0, 1, math.MaxInt32} {
		ctx := ContextWithBufferPolicy(missing, Buffer{PerConnection: size})
		if got := BufferPolicyFromContext(ctx).PerConnection; got != max(size, -1) {
			t.Errorf("buffer %d became %d", size, got)
		}
	}
}

func TestBufferSizeBounds(t *testing.T) {
	t.Setenv(platform.BufferSize, "")
	fallback := readDefaultBufferSize()
	for input, want := range map[string]int32{
		"-2": -1, "-1": -1, "0": -1, "1": 1 << 20, "2047": 2047 << 20,
		"2048": fallback, "4096": fallback, "2147483647": fallback,
	} {
		t.Setenv(platform.BufferSize, input)
		if got := readDefaultBufferSize(); got != want {
			t.Errorf("buffer size %s MiB: got %d, want %d", input, got, want)
		}
	}
}

func TestBoundedSession(t *testing.T) {
	original := Session{
		Timeouts: Timeout{Handshake: math.MinInt64, ConnectionIdle: -2, UplinkOnly: -1, DownlinkOnly: -3},
		Buffer:   Buffer{PerConnection: math.MinInt32},
		Stats:    Stats{UserOnline: true},
	}
	if got := original.Bounded(); got != (Session{Stats: original.Stats, Buffer: Buffer{PerConnection: -1}}) {
		t.Fatalf("bounded session = %+v", got)
	}
	if original.Timeouts.Handshake != math.MinInt64 || original.Buffer.PerConnection != math.MinInt32 {
		t.Fatal("input session changed")
	}
	for _, p := range []Session{{}, SessionDefault(), DefaultManager{}.ForLevel(1)} {
		if p.Bounded() != p {
			t.Errorf("valid policy changed: %+v", p)
		}
	}
}
