package internet

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/dns"
	"github.com/xtls/xray-core/transport/internet/stat"
)

type contextAdapter struct {
	dial func(context.Context, string, string) (net.Conn, error)
}

func (a contextAdapter) Dial(string, string) (net.Conn, error) {
	return nil, errors.New("lost dial context")
}

func (a contextAdapter) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return a.dial(ctx, network, address)
}

func TestRaceDialAdapterDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		deadline := start.Add(3 * testDelay)
		ctx, cancel := context.WithDeadline(t.Context(), deadline)
		defer cancel()
		late, winner := new(countedConn), new(countedConn)
		adapter := contextAdapter{dial: func(attempt context.Context, network, address string) (net.Conn, error) {
			if got, ok := attempt.Deadline(); !ok || got != deadline || network != "tcp" {
				t.Errorf("attempt network %s, deadline %v, want tcp and %v", network, got, deadline)
			}
			if address == net.TCPDestination(net.LocalHostIPv6, 0).NetAddr() {
				<-attempt.Done()
				return late, nil
			}
			if elapsed := time.Since(start); elapsed != testDelay {
				t.Errorf("fallback after %v, want %v", elapsed, testDelay)
			}
			return winner, nil
		}}
		cfg := &SocketConfig{HappyEyeballs: &HappyEyeballsConfig{
			PrioritizeIpv6: true, Interleave: 1, MaxConcurrentTry: 2, TryDelayMs: uint64(testDelay / time.Millisecond),
		}}
		ips := []net.IP{net.LocalHostIP.IP().To16(), net.LocalHostIPv6.IP()}
		conn, err := tcpRaceDial(ctx, WithAdapter(adapter), nil, ips, 0, cfg)
		synctest.Wait()
		if err != nil || conn != winner || winner.closes.Load() != 0 || late.closes.Load() != 1 {
			t.Fatalf("winner %t, err %v, closes %d/%d", conn == winner, err, winner.closes.Load(), late.closes.Load())
		}
		_ = conn.Close()
	})
}

func TestTransportDialOwnership(t *testing.T) {
	const protocol = "test-dial-ownership"
	t.Cleanup(func() { delete(transportDialerCache, protocol) })
	settings := &MemoryStreamConfig{ProtocolName: protocol}
	dest := net.TCPDestination(net.LocalHostIP, 0)
	failure := errors.New("setup failed")
	for _, tc := range []struct {
		name          string
		cancel        bool
		dialErr, want error
	}{
		{"canceled", true, nil, context.Canceled},
		{"partial", false, failure, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			partial := new(countedConn)
			transportDialerCache[protocol] = func(context.Context, net.Destination, *MemoryStreamConfig) (stat.Connection, error) {
				if tc.cancel {
					cancel()
				}
				return partial, tc.dialErr
			}
			conn, err := Dial(ctx, dest, settings)
			if conn != nil || !errors.Is(err, tc.want) || partial.closes.Load() != 1 {
				t.Fatalf("conn %T, err %v, closes %d", conn, err, partial.closes.Load())
			}
		})
	}
}

type dialDNS struct {
	dns.Client
	lookup func(dns.IPOption) ([]net.IP, error)
}

func (d dialDNS) LookupIP(_ string, opt dns.IPOption) ([]net.IP, uint32, error) {
	ips, err := d.lookup(opt)
	return ips, 0, err
}

func TestDialSystemDNSFallback(t *testing.T) {
	previous := dnsClient
	t.Cleanup(func() { dnsClient = previous })
	dest := net.TCPDestination(net.DomainAddress("dial.invalid"), 0)
	cfg := &SocketConfig{
		DomainStrategy: DomainStrategy_FORCE_IP64,
		HappyEyeballs:  &HappyEyeballsConfig{TryDelayMs: 1, MaxConcurrentTry: 2, Interleave: 1},
	}
	t.Run("cancellation stops fallback", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		calls := 0
		dnsClient = dialDNS{lookup: func(dns.IPOption) ([]net.IP, error) {
			calls++
			cancel()
			return nil, dns.ErrEmptyResponse
		}}
		conn, err := DialSystem(ctx, dest, cfg)
		if conn != nil || !errors.Is(err, context.Canceled) || calls != 1 {
			t.Fatalf("conn %T, err %v, queries %d", conn, err, calls)
		}
	})
	t.Run("one usable fallback", func(t *testing.T) {
		answers := []net.IP{nil, net.LocalHostIP.IP().To16(), {1}}
		var queries []dns.IPOption
		dnsClient = dialDNS{lookup: func(opt dns.IPOption) ([]net.IP, error) {
			queries = append(queries, opt)
			return answers, nil
		}}
		winner := new(countedConn)
		installTestDialer(t, func(_ context.Context, d net.Destination, _ *SocketConfig) (net.Conn, error) {
			if d.Address != net.LocalHostIP {
				t.Errorf("unexpected fallback address %v", d.Address)
			}
			return winner, nil
		})
		want := GetDialerStats()
		conn, err := DialSystem(t.Context(), dest, cfg)
		if err != nil || conn != winner {
			t.Fatalf("conn %T, err %v", conn, err)
		}
		_ = conn.Close()
		if len(queries) != 2 || queries[0] != (dns.IPOption{IPv6Enable: true}) || queries[1] != (dns.IPOption{IPv4Enable: true}) {
			t.Fatalf("unexpected queries %v", queries)
		}
		if answers[0] != nil || len(answers[1]) != net.IPv6len || len(answers[2]) != 1 {
			t.Fatal("mutated resolver-owned results")
		}
		want.SystemSuccesses++
		checkDialerStats(t, want)
	})
}

type contextDialDNS struct {
	dialDNS
}

func (contextDialDNS) LookupIPContext(ctx context.Context, _ string, _ dns.IPOption) ([]net.IP, uint32, error) {
	<-ctx.Done()
	return nil, 0, dns.ErrEmptyResponse
}

func TestDialSystemDNSDeadline(t *testing.T) {
	previous := dnsClient
	t.Cleanup(func() { dnsClient = previous })
	dnsClient = contextDialDNS{dialDNS{lookup: func(dns.IPOption) ([]net.IP, error) {
		t.Fatal("used legacy DNS lookup")
		return nil, nil
	}}}
	installTestDialer(t, func(context.Context, net.Destination, *SocketConfig) (net.Conn, error) {
		t.Fatal("dialed after DNS timeout")
		return nil, nil
	})
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), testDelay)
		defer cancel()
		cfg := &SocketConfig{DomainStrategy: DomainStrategy_USE_IP46}
		dest := net.TCPDestination(net.DomainAddress("dial.invalid"), 0)
		conn, err := DialSystem(ctx, dest, cfg)
		if conn != nil || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("conn %T, err %v", conn, err)
		}
	})
}

func TestUDPAddressSelection(t *testing.T) {
	v4 := net.LocalHostIP.IP().To16()
	v6 := net.LocalHostIPv6.IP()
	addrs := []net.IPAddr{{}, {IP: v6, Zone: "lo"}, {IP: v4}}
	for _, tc := range []struct {
		src  net.Address
		want net.IP
		zone string
	}{
		{nil, v4, ""},
		{net.LocalHostIP, v4, ""},
		{net.LocalHostIPv6, v6, "lo"},
	} {
		got, err := selectUDPAddr(tc.src, addrs, 53)
		if err != nil || !got.IP.Equal(tc.want) || got.Port != 53 || got.Zone != tc.zone {
			t.Errorf("source %v got %v, %v", tc.src, got, err)
		}
	}
	if got, err := selectUDPAddr(net.LocalHostIP, addrs[:2], 53); got != nil || !errors.Is(err, dns.ErrEmptyResponse) {
		t.Errorf("unexpected cross-family result %v, %v", got, err)
	}
}

func TestUDPDialCanceledBeforeListen(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	ctx = ContextWithPreConnectAddrValidator(ctx, func(net.Network, net.IP, net.Port) error {
		calls++
		cancel()
		return nil
	})
	for _, address := range []net.Address{net.LocalHostIP, net.DomainAddress("dial.invalid")} {
		conn, err := new(DefaultSystemDialer).Dial(ctx, nil, net.UDPDestination(address, 53), nil)
		if conn != nil {
			_ = conn.Close()
		}
		if conn != nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("conn %T, err %v", conn, err)
		}
	}
	if calls != 1 {
		t.Errorf("validator called %d times", calls)
	}
}
