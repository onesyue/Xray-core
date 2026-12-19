package masque

import (
	"context"
	"errors"
	"net/netip"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/common/protocol"
)

func TestPoolDiagnosticSummary(t *testing.T) {
	require.Equal(t, "pool=unavailable", (*addressPool)(nil).DiagnosticSummary())
	require.Equal(t, "pool=unavailable", new(addressPool).DiagnosticSummary())
	for _, tc := range []struct {
		name, prefix, family string
		capacity             int
	}{
		{"single IPv4", "192.0.2.1/30", "ipv4", 1},
		{"small IPv6", "2001:db8::1/126", "ipv6", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := newAddressPool(netip.MustParsePrefix(tc.prefix))
			require.NoError(t, err)
			cursor := p.next
			require.Equal(t, tc.family+" used=0 exhausted=false", p.DiagnosticSummary())
			require.Equal(t, cursor, p.next)
			addrs := allocateAll(p)
			require.Len(t, addrs, tc.capacity)
			require.Contains(t, p.DiagnosticSummary(), "exhausted=true")
			p.release(addrs[0])
			require.Contains(t, p.DiagnosticSummary(), "exhausted=false")
			addr, ok := p.allocate()
			require.True(t, ok)
			require.Equal(t, addrs[0], addr)
		})
	}
}

func TestServerDiagnosticSummary(t *testing.T) {
	require.Equal(t, "masque server=nil", (*Server)(nil).DiagnosticSummary())
	s, _ := newTestServer(t)
	s.tag = "private-route"
	tunnel, _ := addUserTunnel(t, s, &protocol.MemoryUser{
		Email: "private@example.com", Account: &MemoryAccount{Password: "secret"},
	})
	require.Equal(t, "masque server started=false closed=false routes=2 [ipv4 used=1 exhausted=false] [ipv6 used=1 exhausted=false]", s.DiagnosticSummary())
	s.release(tunnel)
	require.NoError(t, s.Close())
	require.Equal(t, "masque server started=false closed=true routes=0 [ipv4 used=0 exhausted=false] [ipv6 used=0 exhausted=false]", s.DiagnosticSummary())
}

func TestConcurrentPoolDiagnostics(t *testing.T) {
	s, _ := newTestServer(t)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 32 {
				tunnel := newServerTunnel(newFakeTunnelConn(), nil)
				for _, pool := range s.pools {
					addr, ok := pool.allocate()
					if !ok {
						t.Error("unexpected pool exhaustion")
						break
					}
					tunnel.addrs = append(tunnel.addrs, addr)
				}
				if !s.register(tunnel) {
					t.Error("registration failed")
				}
				s.DiagnosticSummary()
				s.release(tunnel)
			}
		})
	}
	wg.Wait()
	require.Equal(t, "masque server started=false closed=false routes=0 [ipv4 used=0 exhausted=false] [ipv6 used=0 exhausted=false]", s.DiagnosticSummary())
}

func TestClientDiagnosticSummaryDuringClose(t *testing.T) {
	require.Equal(t, "masque client=nil", (*Client)(nil).DiagnosticSummary())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := &Client{ctx: ctx, cancel: cancel, lastErr: errors.New("private dial error")}
	conn := &tunnel{done: make(chan struct{}), onClose: c.removeTunnel}
	c.tunnels = map[*tunnel]struct{}{conn: {}}
	const open = "masque client tunnels=1 closed=false"
	const closed = "masque client tunnels=0 closed=true"
	require.Equal(t, open, c.DiagnosticSummary())
	var wg sync.WaitGroup
	wg.Go(func() { c.Close() })
	wg.Go(func() { conn.close() })
	for range 32 {
		got := c.DiagnosticSummary()
		if got != open && got != closed && got != "masque client tunnels=0 closed=false" {
			t.Errorf("inconsistent pool snapshot %q", got)
		}
	}
	wg.Wait()
	require.Equal(t, closed, c.DiagnosticSummary())
}
