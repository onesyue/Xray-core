package inbound

import (
	"context"
	"io"
	"net"
	"strings"
	"testing"

	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/proxy/vless"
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
		err := h.Process(context.Background(), xnet.Network_TCP, conn, nil)
		conn.Close()
		if <-done != nil || err == nil {
			t.Fatalf("unexpected fallback decision at length %d: err=%v", n, err)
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
	err := h.Process(context.Background(), xnet.Network_TCP, finalHandshakeRead{conn}, nil)
	if err == nil || !strings.Contains(err.Error(), `failed to find the default "name" config`) {
		t.Fatalf("final bytes did not reach the header decoder fallback path, err %v", err)
	}
}
