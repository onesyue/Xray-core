package internet

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/dns"
)

type raceDNSClient struct{ dns.Client }

func (raceDNSClient) LookupIP(string, dns.IPOption) ([]net.IP, uint32, error) {
	return []net.IP{net.LocalHostIPv6.IP(), net.LocalHostIP.IP()}, 0, nil
}

func TestDialSystemRaceStats(t *testing.T) {
	previous := dnsClient
	dnsClient = raceDNSClient{}
	t.Cleanup(func() { dnsClient = previous })
	installTestDialer(t, func(_ context.Context, dest net.Destination, _ *SocketConfig) (net.Conn, error) {
		if !dest.Address.Family().IsIPv4() {
			t.Error("应先拨打排序后的首选地址")
		}
		return new(countedConn), nil
	})

	cfg := &SocketConfig{
		DomainStrategy: DomainStrategy_USE_IP,
		HappyEyeballs:  &HappyEyeballsConfig{TryDelayMs: 1, MaxConcurrentTry: 1, Interleave: 1},
	}
	want := GetDialerStats()
	dest := net.TCPDestination(net.DomainAddress("dial.invalid"), 0)
	conn, err := DialSystem(t.Context(), dest, cfg)
	if err != nil || conn == nil {
		t.Fatal("主选拨号失败")
	}
	conn.Close()
	want.HappyEyeballsAttempts++
	want.HappyEyeballsPrimaryWins++
	want.SystemSuccesses++
	checkDialerStats(t, want)
}

func TestDialSystemConcurrentStats(t *testing.T) {
	installTestDialer(t, func(_ context.Context, dest net.Destination, _ *SocketConfig) (net.Conn, error) {
		switch dest.Port {
		case 1:
			return nil, errors.New("拨号失败")
		case 2:
			return nil, fmt.Errorf("拨号取消 %w", context.Canceled)
		case 3:
			return nil, context.DeadlineExceeded
		default:
			return new(countedConn), nil
		}
	})

	want := GetDialerStats()
	const rounds = 16
	var wg sync.WaitGroup
	for range rounds {
		wg.Go(func() {
			for port := range 4 {
				dest := net.TCPDestination(net.LocalHostIP, net.Port(port))
				conn, _ := DialSystem(t.Context(), dest, nil)
				if conn != nil {
					conn.Close()
				}
				_ = GetDialerStats()
			}
		})
	}
	wg.Wait()
	want.SystemSuccesses += rounds
	want.SystemFailures += rounds
	want.SystemCancellations += 2 * rounds
	checkDialerStats(t, want)
}
