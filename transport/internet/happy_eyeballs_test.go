package internet

import (
	"context"
	"math"
	"slices"
	"testing"

	"github.com/xtls/xray-core/common/net"
)

func TestHappyEyeballsInvalidInputs(t *testing.T) {
	valid := &SocketConfig{HappyEyeballs: &HappyEyeballsConfig{MaxConcurrentTry: 1}}
	pair := []net.IP{net.ParseIP("192.0.2.1"), net.ParseIP("2001:db8::1")}
	for _, tc := range []struct {
		name string
		ips  []net.IP
		cfg  *SocketConfig
	}{
		{"空列表", nil, valid},
		{"单个目标", pair[:1], valid},
		{"无效地址", []net.IP{nil, {1, 2, 3}}, valid},
		{"缺少套接字配置", pair, nil},
		{"缺少竞速配置", pair, &SocketConfig{}},
		{"并发数为零", pair, &SocketConfig{HappyEyeballs: &HappyEyeballsConfig{}}},
		{"延迟溢出", pair, &SocketConfig{HappyEyeballs: &HappyEyeballsConfig{MaxConcurrentTry: 1, TryDelayMs: math.MaxUint64}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			conn, err := TcpRaceDial(ctx, nil, tc.ips, 0, tc.cfg, "")
			if conn != nil || err == nil || err == context.Canceled {
				t.Fatal("应在拨号之前拒绝无效输入")
			}
		})
	}
}

func TestHappyEyeballsDiag(t *testing.T) {
	v4 := net.IP{192, 0, 2, 1}
	mapped := net.ParseIP("::ffff:192.0.2.2")
	v6 := net.ParseIP("2001:db8::1")
	mixed := []net.IP{v6, v4, mapped, v6, v4, v6, v6}
	for _, tc := range []struct {
		name       string
		ips        []net.IP
		prefer6    bool
		interleave uint32
		want       []int
	}{
		{"空列表", nil, false, 1, nil},
		{"全无效", []net.IP{nil, {}, {1}}, true, 1, nil},
		{"单个目标", []net.IP{v4}, true, 1, []int{0}},
		{"仅 IPv4", []net.IP{v4, mapped, v4}, true, 1, []int{0, 1, 2}},
		{"仅 IPv6", []net.IP{v6, v6}, false, 2, []int{0, 1}},
		{"优先 IPv4", mixed, false, 1, []int{1, 0, 2, 3, 4, 5, 6}},
		{"优先 IPv6", mixed, true, 2, []int{0, 3, 1, 2, 5, 6, 4}},
		{"不交错", mixed, false, 0, []int{1, 2, 4, 0, 3, 5, 6}},
		{"最大步长", mixed, true, math.MaxUint32, []int{0, 3, 5, 6, 1, 2, 4}},
		{"跳过无效地址", []net.IP{nil, v6, {}, mapped, v4}, false, 1, []int{3, 1, 4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := make([]net.IP, len(tc.ips))
			for i, ip := range tc.ips {
				before[i] = slices.Clone(ip)
			}
			plan := DiagnoseHappyEyeballs(tc.ips, tc.prefer6, tc.interleave)
			sorted := sortIPs(tc.ips, tc.prefer6, tc.interleave)
			if len(plan) != len(tc.want) || len(sorted) != len(tc.want) {
				t.Fatalf("预览候选数为 %d，拨号候选数为 %d，期望 %d", len(plan), len(sorted), len(tc.want))
			}
			for i, index := range tc.want {
				family := net.AddressFamilyIPv6
				if before[index].To4() != nil {
					family = net.AddressFamilyIPv4
				}
				if plan[i].Index != index || plan[i].Family != family || !sorted[i].Equal(before[index]) {
					t.Fatalf("第 %d 个候选的下标或地址族不符，计划为 %v", i+1, plan)
				}
			}
			if !slices.EqualFunc(tc.ips, before, slices.Equal[net.IP]) {
				t.Fatal("诊断改变了输入地址")
			}
		})
	}
}
