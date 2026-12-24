package internet

import (
	"context"
	"math"
	"time"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"google.golang.org/protobuf/proto"
)

type dialResult struct {
	err      error
	conn     net.Conn
	index    int
	accepted chan bool
}

func TcpRaceDial(ctx context.Context, src net.Address, ips []net.IP, port net.Port, sockopt *SocketConfig, _ string) (net.Conn, error) {
	errors.LogDebug(ctx, "开始竞速拨号，候选数为 ", len(ips))
	conn, err := tcpRaceDial(ctx, effectiveSystemDialer, src, ips, port, sockopt)
	if err == nil {
		errors.LogDebug(ctx, "竞速拨号已建立连接")
	} else if ctx.Err() == nil {
		errors.LogDebug(ctx, "竞速拨号未建立连接")
	}
	return conn, err
}

func tcpRaceDial(ctx context.Context, dialer SystemDialer, src net.Address, ips []net.IP, port net.Port, sockopt *SocketConfig) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		dialerCounters.canceledRaces.Add(1)
		return nil, err
	}
	cfg := sockopt.GetHappyEyeballs()
	if cfg.GetMaxConcurrentTry() == 0 {
		return nil, errors.New("竞速拨号的最大并发数必须大于零")
	}
	if cfg.TryDelayMs > math.MaxInt64/uint64(time.Millisecond) {
		return nil, errors.New("竞速拨号的尝试间隔超出范围")
	}
	ips = sortIPs(ips, cfg.PrioritizeIpv6, cfg.Interleave)
	if len(ips) < 2 {
		return nil, errors.New("竞速拨号至少需要两个有效地址")
	}

	// A losing dialer may still be using nested options after the caller
	// gets the winner and reuses its configuration.
	sockopt = proto.CloneOf(sockopt)
	delay := time.Duration(cfg.TryDelayMs) * time.Millisecond
	attemptCtx, cancel := context.WithCancel(ctx)
	// Only a worker whose result is received waits for an ownership decision.
	// Keep results unbuffered so nobody waits for a decision after we exit.
	results := make(chan dialResult)
	var active uint32
	defer func() {
		cancel()
		if active != 0 {
			dialerCounters.canceledAttempts.Add(uint64(active))
		}
	}()

	next := 0
	timer := time.NewTimer(0)
	defer timer.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case r := <-results:
			canceled := ctx.Err() != nil
			if r.conn != nil {
				// Close can block. Leave rejected connections with their worker.
				r.accepted <- !canceled
			}
			if canceled {
				break
			}
			active--
			if r.err == nil {
				if r.index == 0 {
					dialerCounters.primaryWins.Add(1)
				} else {
					dialerCounters.fallbackWins.Add(1)
				}
				return r.conn, nil
			}
			if isDialCancellation(r.err) {
				dialerCounters.canceledAttempts.Add(1)
			} else {
				dialerCounters.failedAttempts.Add(1)
			}
			if next < len(ips) {
				timer.Reset(0)
			} else if active == 0 {
				return nil, r.err
			}

		case <-timer.C:
			if ctx.Err() != nil {
				break
			}
			if next >= len(ips) || active >= cfg.MaxConcurrentTry {
				continue
			}
			dest := net.TCPDestination(net.IPAddress(ips[next]), port)
			dialerCounters.attempts.Add(1)
			go tcpTryDial(attemptCtx, dialer, src, dest, sockopt, next, results)
			active++
			next++
			if next < len(ips) && active < cfg.MaxConcurrentTry {
				timer.Reset(delay)
			}
		}
	}
	dialerCounters.canceledRaces.Add(1)
	return nil, ctx.Err()
}

// sortIPs interleaves valid addresses according to RFC 8305.
func sortIPs(ips []net.IP, prioritizeIPv6 bool, interleave uint32) []net.IP {
	if len(ips) == 0 {
		return ips
	}
	ip4 := make([]net.IP, 0, len(ips))
	ip6 := make([]net.IP, 0, len(ips))
	for _, ip := range ips {
		if v4 := ip.To4(); v4 != nil {
			ip4 = append(ip4, v4)
		} else if len(ip) == net.IPv6len {
			ip6 = append(ip6, ip)
		}
	}

	if len(ip4) == 0 {
		return ip6
	}
	if len(ip6) == 0 {
		return ip4
	}

	newIPs := make([]net.IP, 0, len(ips))
	consumeIP4 := 0
	consumeIP6 := 0
	consumeTurn := uint32(0)
	ip4turn := true
	if prioritizeIPv6 {
		ip4turn = false
	}
	for {
		if ip4turn {
			newIPs = append(newIPs, ip4[consumeIP4])
			consumeIP4++
			if consumeIP4 == len(ip4) {
				newIPs = append(newIPs, ip6[consumeIP6:]...)
				break
			}
			consumeTurn++
			if consumeTurn == interleave {
				ip4turn = false
				consumeTurn = uint32(0)
			}
		} else {
			newIPs = append(newIPs, ip6[consumeIP6])
			consumeIP6++
			if consumeIP6 == len(ip6) {
				newIPs = append(newIPs, ip4[consumeIP4:]...)
				break
			}
			consumeTurn++
			if consumeTurn == interleave {
				ip4turn = true
				consumeTurn = uint32(0)
			}
		}
	}

	return newIPs
}

func tcpTryDial(ctx context.Context, dialer SystemDialer, src net.Address, dest net.Destination, sockopt *SocketConfig, index int, results chan<- dialResult) {
	conn, err := dialSystemOnce(ctx, dialer, src, dest, sockopt)
	r := dialResult{conn: conn, err: err, index: index}
	if conn != nil {
		r.accepted = make(chan bool, 1)
	}
	select {
	case results <- r:
		// After delivery only the coordinator can decide. Even a winner's
		// attempt context is canceled when the race returns.
		if conn == nil || <-r.accepted {
			return
		}
	case <-ctx.Done():
	}
	if conn != nil {
		conn.Close()
	}
}
