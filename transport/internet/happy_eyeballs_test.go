package internet

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/net"
)

type testDialFunc func(context.Context, net.Destination, *SocketConfig) (net.Conn, error)

func (f testDialFunc) Dial(ctx context.Context, _ net.Address, dest net.Destination, cfg *SocketConfig) (net.Conn, error) {
	return f(ctx, dest, cfg)
}

func (testDialFunc) DestIpAddress() net.IP { return nil }

func installTestDialer(t *testing.T, dial testDialFunc) {
	t.Helper()
	previous := effectiveSystemDialer
	UseAlternativeSystemDialer(dial)
	t.Cleanup(func() { UseAlternativeSystemDialer(previous) })
}

type countedConn struct {
	net.Conn
	closes atomic.Int32
}

func (c *countedConn) Close() error {
	c.closes.Add(1)
	return nil
}

const testDelay = 50 * time.Millisecond

func raceTwo(ctx context.Context, limit uint32, dial testDialFunc) (net.Conn, error) {
	ips := []net.IP{net.LocalHostIPv6.IP(), net.LocalHostIP.IP()}
	cfg := &SocketConfig{HappyEyeballs: &HappyEyeballsConfig{
		TryDelayMs: uint64(testDelay / time.Millisecond), MaxConcurrentTry: limit, Interleave: 1,
	}}
	return tcpRaceDial(ctx, dial, nil, ips, 0, cfg)
}

func checkDialerStats(t *testing.T, want DialerStats) {
	t.Helper()
	if got := GetDialerStats(); got != want {
		t.Errorf("拨号计数为 %+v，预期 %+v", got, want)
	}
}

func TestRaceDialLateLoser(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		want := GetDialerStats()
		winner, late := new(countedConn), new(countedConn)
		release := make(chan struct{})
		fallback := make(chan struct{})
		var primaryCtx context.Context
		start := time.Now()
		cfg := &SocketConfig{Mark: 1, HappyEyeballs: &HappyEyeballsConfig{
			TryDelayMs: uint64(testDelay / time.Millisecond), MaxConcurrentTry: 2, Interleave: 1,
		}}
		dial := testDialFunc(func(ctx context.Context, dest net.Destination, opt *SocketConfig) (net.Conn, error) {
			if dest.Address.Family().IsIPv4() {
				primaryCtx = ctx
				<-release // Simulate an adapter without context support.
				if opt.Mark != 1 || opt.HappyEyeballs.Interleave != 1 {
					t.Error("迟到的拨号读取了调用方复用的配置")
				}
				return late, nil
			}
			close(fallback)
			return winner, nil
		})
		done := make(chan struct{})
		go func() {
			defer close(done)
			ips := []net.IP{net.LocalHostIPv6.IP(), net.LocalHostIP.IP()}
			conn, err := tcpRaceDial(t.Context(), dial, nil, ips, 0, cfg)
			if conn != winner || err != nil {
				t.Error("未返回备选连接")
			}
		}()
		<-fallback
		synctest.Wait()
		if time.Since(start) != testDelay {
			t.Error("备选拨号未遵守设定的延迟")
		}
		select {
		case <-done:
			cfg.Mark++
			cfg.HappyEyeballs.Interleave++
		default:
			t.Error("胜出连接被迟到的拨号阻塞")
		}
		if primaryCtx == nil || primaryCtx.Err() != context.Canceled {
			t.Error("未取消仍在进行的拨号")
		}
		want.HappyEyeballsAttempts += 2
		want.HappyEyeballsFallbackWins++
		want.HappyEyeballsCanceledAttempts++
		checkDialerStats(t, want)
		close(release)
		synctest.Wait()
		if late.closes.Load() != 1 || winner.closes.Load() != 0 {
			t.Error("应只关闭迟到的连接一次")
		}
		winner.Close()
		checkDialerStats(t, want)
	})
}

func TestRaceDialCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		want := GetDialerStats()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		late := new(countedConn)
		release := make(chan struct{})
		started := make(chan struct{}, 2)
		dial := func(context.Context, net.Destination, *SocketConfig) (net.Conn, error) {
			started <- struct{}{}
			<-release
			return late, nil
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			conn, err := raceTwo(ctx, 2, dial)
			if conn != nil || !errors.Is(err, context.Canceled) {
				t.Error("取消时应返回上下文错误")
			}
		}()
		<-started
		cancel()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Error("取消后仍在等待拨号返回")
		}
		close(release)
		synctest.Wait()
		if late.closes.Load() != 1 || len(started) != 0 {
			t.Error("取消后应只清理已启动的拨号")
		}
		want.HappyEyeballsAttempts++
		want.HappyEyeballsCanceledAttempts++
		want.HappyEyeballsCanceledRaces++
		checkDialerStats(t, want)
	})
}

func TestRaceDialAlreadyCanceled(t *testing.T) {
	want := GetDialerStats()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	dial := func(context.Context, net.Destination, *SocketConfig) (net.Conn, error) {
		t.Error("已取消的上下文不应启动拨号")
		return nil, context.Canceled
	}
	conn, err := raceTwo(ctx, 2, dial)
	if conn != nil || !errors.Is(err, context.Canceled) {
		t.Error("未返回取消错误")
	}
	want.HappyEyeballsCanceledRaces++
	checkDialerStats(t, want)
}

// Cancel on the coordinator's next check after the dial succeeds. The
// worker checks its own child context before handing off the connection.
type cancelOnHandoff struct {
	context.Context
	cancel context.CancelFunc
	dialed atomic.Bool
}

func (c *cancelOnHandoff) Err() error {
	if c.dialed.Load() {
		c.cancel()
	}
	return c.Context.Err()
}

type blockingCloseConn struct {
	countedConn
	release chan struct{}
}

func (c *blockingCloseConn) Close() error {
	<-c.release
	return c.countedConn.Close()
}

func TestHappyEyeballsCancelDuringHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		want := GetDialerStats()
		parent, cancel := context.WithCancel(t.Context())
		defer cancel()
		ctx := &cancelOnHandoff{Context: parent, cancel: cancel}
		late := &blockingCloseConn{release: make(chan struct{})}
		done := make(chan struct{})
		go func() {
			defer close(done)
			conn, err := raceTwo(ctx, 1, func(context.Context, net.Destination, *SocketConfig) (net.Conn, error) {
				synctest.Wait() // The coordinator is waiting for this result.
				ctx.dialed.Store(true)
				return late, nil
			})
			if conn != nil || !errors.Is(err, context.Canceled) {
				t.Errorf("交接时取消应返回取消错误，实际为 %T, %v", conn, err)
			}
		}()
		<-parent.Done()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Error("取消返回被连接关闭阻塞")
		}
		close(late.release)
		synctest.Wait()
		if got := late.closes.Load(); got != 1 {
			t.Errorf("取消后连接关闭了 %d 次，预期一次", got)
		}
		want.HappyEyeballsAttempts++
		want.HappyEyeballsCanceledAttempts++
		want.HappyEyeballsCanceledRaces++
		checkDialerStats(t, want)
	})
}

func TestRaceDialFailedConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		want := GetDialerStats()
		failed := new(countedConn)
		lastErr := errors.New("备选拨号失败")
		dial := func(_ context.Context, dest net.Destination, _ *SocketConfig) (net.Conn, error) {
			if dest.Address.Family().IsIPv4() {
				return failed, errors.New("主选拨号失败")
			}
			return nil, lastErr
		}
		start := time.Now()
		conn, err := raceTwo(t.Context(), 1, dial)
		if conn != nil || err != lastErr || failed.closes.Load() != 1 {
			t.Error("应关闭失败的连接并保留最后一次错误")
		}
		if time.Since(start) != 0 {
			t.Error("主选失败后应立即尝试备选")
		}
		want.HappyEyeballsAttempts += 2
		want.HappyEyeballsFailedAttempts += 2
		checkDialerStats(t, want)
	})
}

func TestRaceDialTwoSuccesses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		want := GetDialerStats()
		primary, fallback := new(countedConn), new(countedConn)
		both := make(chan struct{})
		conn, err := raceTwo(t.Context(), 2, func(_ context.Context, dest net.Destination, _ *SocketConfig) (net.Conn, error) {
			if dest.Address.Family().IsIPv4() {
				<-both
				return primary, nil
			}
			close(both)
			return fallback, nil
		})
		synctest.Wait()
		if err != nil || (conn != primary && conn != fallback) {
			t.Fatal("应返回其中一个成功的连接")
		}
		if conn == primary {
			want.HappyEyeballsPrimaryWins++
		} else {
			want.HappyEyeballsFallbackWins++
		}
		want.HappyEyeballsAttempts += 2
		want.HappyEyeballsCanceledAttempts++
		checkDialerStats(t, want)
		conn.Close()
		if primary.closes.Load() != 1 || fallback.closes.Load() != 1 {
			t.Error("两个连接都应恰好关闭一次")
		}
	})
}

func TestRaceDialDeadlineAtLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		want := GetDialerStats()
		ctx, cancel := context.WithTimeout(t.Context(), 2*testDelay)
		defer cancel()
		conn, err := raceTwo(ctx, 1, func(ctx context.Context, _ net.Destination, _ *SocketConfig) (net.Conn, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
		if conn != nil || !errors.Is(err, context.DeadlineExceeded) {
			t.Error("应保留超时错误")
		}
		want.HappyEyeballsAttempts++
		want.HappyEyeballsCanceledAttempts++
		want.HappyEyeballsCanceledRaces++
		checkDialerStats(t, want)
	})
}

func TestRaceDialEmptyResult(t *testing.T) {
	want := GetDialerStats()
	conn, err := raceTwo(t.Context(), 1, func(context.Context, net.Destination, *SocketConfig) (net.Conn, error) {
		return nil, nil
	})
	if conn != nil || err == nil {
		t.Error("无连接且无错误的结果应按失败处理")
	}
	want.HappyEyeballsAttempts += 2
	want.HappyEyeballsFailedAttempts += 2
	checkDialerStats(t, want)
}
