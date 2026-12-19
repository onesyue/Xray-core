package internet_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/testing/servers/tcp"
	. "github.com/xtls/xray-core/transport/internet"
)

func TestTCPFastOpen(t *testing.T) {
	tcpServer := tcp.Server{
		MsgProcessor: func(b []byte) []byte {
			return b
		},
	}
	dest, err := tcpServer.StartContext(context.Background(), &SocketConfig{Tfo: 256})
	common.Must(err)
	defer tcpServer.Close()

	ctx := context.Background()
	dialer := DefaultSystemDialer{}
	conn, err := dialer.Dial(ctx, nil, dest, &SocketConfig{
		Tfo: 1,
	})
	common.Must(err)
	defer conn.Close()

	_, err = conn.Write([]byte("abcd"))
	common.Must(err)

	b := buf.New()
	common.Must2(b.ReadFrom(conn))
	if r := cmp.Diff(b.Bytes(), []byte("abcd")); r != "" {
		t.Fatal(r)
	}
}

func TestSockoptParseTFOValue(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  *SocketConfig
		want int
	}{
		{"无配置", nil, -1},
		{"未设置", &SocketConfig{}, -1},
		{"禁用", &SocketConfig{Tfo: -1}, 0},
		{"最小值", &SocketConfig{Tfo: -1 << 31}, 0},
		{"启用", &SocketConfig{Tfo: 1}, 1},
		{"最大值", &SocketConfig{Tfo: 1<<31 - 1}, 1<<31 - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.cfg.ParseTFOValue(); got != tc.want {
				t.Fatalf("快速打开选项解析为 %d，期望 %d", got, tc.want)
			}
		})
	}
}

func TestSockoptBindError(t *testing.T) {
	for _, err := range []*BindError{nil, {}, NewBindError(nil)} {
		if err.Unwrap() != nil || err.Error() != "绑定网络接口失败" {
			t.Fatal("缺少原因时应安全返回绑定错误")
		}
	}
	cause := errors.New("接口不可用")
	if !errors.Is(NewBindError(cause), cause) {
		t.Fatal("绑定错误应保留原始原因")
	}
}
