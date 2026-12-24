package internet

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/xtls/xray-core/common/net"
)

func TestDialKeepAliveSigns(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // Stop before any network I/O when validation succeeds.
	dest := net.TCPDestination(net.DomainAddress("dial.invalid"), 0)
	for _, tc := range []struct {
		name           string
		idle, interval int32
		conflict       bool
	}{
		{"正数乘积溢出", math.MaxInt32, 2, false},
		{"异号乘积溢出", math.MinInt32, 2, true},
		{"零值", 0, -1, false},
		{"异号", 1, -1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := new(DefaultSystemDialer).Dial(ctx, nil, dest, &SocketConfig{
				TcpKeepAliveIdle: tc.idle, TcpKeepAliveInterval: tc.interval,
			})
			if tc.conflict {
				if err == nil || !strings.Contains(err.Error(), "invalid TcpKeepAliveIdle") {
					t.Error("未拒绝异号的保活参数")
				}
			} else if !errors.Is(err, context.Canceled) {
				t.Error("合法保活参数未通过校验")
			}
		})
	}
}

func TestRejectedDialerController(t *testing.T) {
	previous := Controllers
	t.Cleanup(func() { Controllers = previous })
	Controllers = nil
	installTestDialer(t, func(context.Context, net.Destination, *SocketConfig) (net.Conn, error) {
		t.Fatal("注册控制器不应触发拨号")
		return nil, nil
	})
	err := RegisterDialerController(func(string, string, syscall.RawConn) error { return nil })
	if err == nil || len(Controllers) != 0 {
		t.Error("注册失败后不应留下控制器")
	}
}

func TestDialerControllerConcurrentRegistration(t *testing.T) {
	previous := Controllers
	Controllers = nil
	t.Cleanup(func() { Controllers = previous })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	dest := net.TCPDestination(net.DomainAddress("dial.invalid"), 0)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if err := RegisterDialerController(func(string, string, syscall.RawConn) error { return nil }); err != nil {
				t.Error("控制器注册失败")
			}
		})
		wg.Go(func() {
			_, err := new(DefaultSystemDialer).Dial(ctx, nil, dest, nil)
			if !errors.Is(err, context.Canceled) {
				t.Error("拨号未按预期取消")
			}
		})
	}
	wg.Wait()
	if len(Controllers) != 8 {
		t.Error("并发注册时丢失控制器")
	}
}
