package inbound

import (
	"context"
	"io"
	"net"
	"testing"

	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/proxy/vless"
	"github.com/xtls/xray-core/proxy/vless/encoding"
)

func TestInboundDirectFallbackThreshold(t *testing.T) {
	h := Handler{
		policyManager: policy.DefaultManager{},
		validator:     new(vless.MemoryValidator),
		// Stop at fallback selection without dialing a destination.
		fallbacks: make(map[string]map[string]map[string]*Fallback),
	}
	for _, n := range []int{17, 18} {
		conn, peer := net.Pipe()
		done := make(chan error, 1)
		go func() {
			defer peer.Close()
			_, err := peer.Write(make([]byte, n))
			done <- err
		}()
		want := encoding.ReadHandshakeStats()
		want.Failures++
		want.Fallbacks++
		if n == 18 {
			want.AuthRejections++
		}
		err := h.Process(context.Background(), xnet.Network_TCP, conn, nil)
		conn.Close()
		if <-done != nil || err == nil || encoding.ReadHandshakeStats() != want {
			t.Fatalf("unexpected fallback decision at length %d", n)
		}
	}
}

type finalHandshakeRead struct{ net.Conn }

func (c finalHandshakeRead) Read(p []byte) (int, error) {
	clear(p[:18])
	return 18, io.EOF
}

func TestInboundFirstReadWithEOF(t *testing.T) {
	h := Handler{
		policyManager: policy.DefaultManager{},
		validator:     new(vless.MemoryValidator),
		fallbacks:     make(map[string]map[string]map[string]*Fallback),
	}
	conn, peer := net.Pipe()
	defer func() {
		_ = conn.Close()
		_ = peer.Close()
	}()
	before := encoding.ReadHandshakeStats()
	err := h.Process(context.Background(), xnet.Network_TCP, finalHandshakeRead{conn}, nil)
	if err == nil || encoding.ReadHandshakeStats().AuthRejections != before.AuthRejections+1 {
		t.Fatalf("final bytes did not reach the header decoder, err %v", err)
	}
}
