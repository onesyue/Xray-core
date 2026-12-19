package internet

import (
	"context"
	"math"
	"time"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
)

type result struct {
	err   error
	conn  net.Conn
	index int
}

func TcpRaceDial(ctx context.Context, src net.Address, ips []net.IP, port net.Port, sockopt *SocketConfig, _ string) (net.Conn, error) {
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

	tryDelayMs := time.Duration(cfg.TryDelayMs) * time.Millisecond
	maxConcurrentTry := cfg.MaxConcurrentTry

	newCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	resultCh := make(chan *result, len(ips))
	nextTryIndex := 0
	activeNum := uint32(0)
	timer := time.NewTimer(0)
	var winConn net.Conn
	errors.LogDebug(ctx, "开始竞速拨号，候选数为 ", len(ips))
	for {
		select {
		case r := <-resultCh:
			activeNum--
			select {
			case <-ctx.Done():
				cancel()
				timer.Stop()
				if winConn != nil {
					winConn.Close()
				}
				if r.conn != nil {
					r.conn.Close()
				}
				if activeNum == 0 {
					return nil, ctx.Err()
				}
				continue
			default:
				if r.conn != nil {
					cancel()
					timer.Stop()
					if winConn == nil {
						winConn = r.conn
						errors.LogDebug(ctx, "竞速拨号已建立连接，候选序号为 ", r.index+1)
					} else {
						r.conn.Close()
					}
				}
				if winConn != nil && activeNum == 0 {
					return winConn, nil
				}
				if winConn != nil {
					continue
				}
				if nextTryIndex < len(ips) {
					timer.Reset(0)
					continue
				}
				if activeNum == 0 {
					errors.LogDebug(ctx, "竞速拨号未建立连接")
					return nil, r.err
				}
				timer.Stop()
				continue
			}

		case <-timer.C:
			if nextTryIndex == len(ips) || activeNum == maxConcurrentTry {
				panic("impossible situation")
			}
			go tcpTryDial(newCtx, src, sockopt, ips[nextTryIndex], port, nextTryIndex, resultCh)
			activeNum++
			nextTryIndex++
			if nextTryIndex == len(ips) || activeNum == maxConcurrentTry {
				timer.Stop()
			} else {
				timer.Reset(tryDelayMs)
			}
			continue
		}
	}
}

// HappyEyeballsAttempt identifies a candidate by its zero-based input index
// and address family, without retaining the address.
type HappyEyeballsAttempt struct {
	Index  int
	Family net.AddressFamily
}

// DiagnoseHappyEyeballs returns the dial order without dialing or modifying ips.
// Invalid addresses are omitted. A zero interleave exhausts the preferred family first.
func DiagnoseHappyEyeballs(ips []net.IP, prioritizeIPv6 bool, interleave uint32) []HappyEyeballsAttempt {
	var v4, v6 []HappyEyeballsAttempt
	for i, ip := range ips {
		switch {
		case ip.To4() != nil:
			v4 = append(v4, HappyEyeballsAttempt{i, net.AddressFamilyIPv4})
		case len(ip) == net.IPv6len:
			v6 = append(v6, HappyEyeballsAttempt{i, net.AddressFamilyIPv6})
		}
	}

	first, second := v4, v6
	if prioritizeIPv6 {
		first, second = second, first
	}
	if interleave == 0 || len(first) == 0 || len(second) == 0 {
		return append(first, second...)
	}
	plan := make([]HappyEyeballsAttempt, 0, len(first)+len(second))
	for len(first) != 0 && len(second) != 0 {
		n := min(uint64(interleave), uint64(len(first)))
		plan = append(plan, first[:n]...)
		first, second = second, first[n:]
	}
	plan = append(plan, first...)
	return append(plan, second...)
}

func sortIPs(ips []net.IP, prioritizeIPv6 bool, interleave uint32) []net.IP {
	plan := DiagnoseHappyEyeballs(ips, prioritizeIPv6, interleave)
	sorted := make([]net.IP, len(plan))
	for i, attempt := range plan {
		sorted[i] = ips[attempt.Index]
	}
	return sorted
}

func tcpTryDial(ctx context.Context, src net.Address, sockopt *SocketConfig, ip net.IP, port net.Port, index int, resultCh chan<- *result) {
	conn, err := effectiveSystemDialer.Dial(ctx, src, net.Destination{Address: net.IPAddress(ip), Network: net.Network_TCP, Port: port}, sockopt)
	select {
	case <-ctx.Done():
		if conn != nil {
			conn.Close()
		}
		resultCh <- &result{err: ctx.Err(), index: index}
		return
	default:
		if err != nil {
			resultCh <- &result{err: err, index: index}
			return
		}
		resultCh <- &result{conn: conn, index: index}
		return
	}
}
