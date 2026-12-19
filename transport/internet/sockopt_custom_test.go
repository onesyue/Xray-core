//go:build linux || darwin || windows

package internet

import (
	"strings"
	"testing"
)

func TestOutboundCustomOptionErrors(t *testing.T) {
	const invalid = "invalid-number"
	for _, tc := range []struct {
		name   string
		option *CustomSockopt
	}{
		{"选项", &CustomSockopt{Opt: invalid, Type: "str"}},
		{"层级", &CustomSockopt{Opt: "1", Level: invalid, Type: "int", Value: "1"}},
		{"整数", &CustomSockopt{Opt: "1", Type: "int", Value: invalid}},
		{"溢出", &CustomSockopt{Opt: "1", Type: "int", Value: strings.Repeat("9", 40)}},
		{"层级截断", &CustomSockopt{Level: "4294967296", Opt: "1", Type: "int", Value: "1"}},
		{"编号截断", &CustomSockopt{Opt: "4294967297", Type: "str"}},
		{"负数截断", &CustomSockopt{Opt: "1", Type: "int", Value: "-2147483649"}},
		{"空项", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &SocketConfig{CustomSockopt: []*CustomSockopt{tc.option}}
			err := applyOutboundSocketOptions("tcp4", "", ^uintptr(0), cfg)
			if err == nil || !strings.Contains(err.Error(), "自定义套接字选项") || strings.Contains(err.Error(), invalid) {
				t.Fatal("应在系统调用前拒绝无效参数且不回显原值")
			}
		})
	}
	cfg := &SocketConfig{CustomSockopt: []*CustomSockopt{{Opt: invalid, Network: "udp"}}}
	if err := applyOutboundSocketOptions("tcp4", "", ^uintptr(0), cfg); err != nil {
		t.Error("不匹配的网络应跳过选项校验")
	}
}

func TestParseOutboundSockopt(t *testing.T) {
	level, opt, value, err := parseOutboundSockopt(&CustomSockopt{Opt: "2", Type: "int", Value: "-1"})
	if err != nil || level != 6 || opt != 2 || value != -1 {
		t.Error("未保留默认层级或有符号整数值")
	}
	level, opt, _, err = parseOutboundSockopt(&CustomSockopt{Level: "0", Opt: "3", Type: "str", Value: "test"})
	if err != nil || level != 0 || opt != 3 {
		t.Error("应保留显式层级并允许非数字字符串")
	}
	_, _, value, err = parseOutboundSockopt(&CustomSockopt{Opt: "1", Type: "int", Value: "4294967295"})
	if err != nil || uint32(value) != ^uint32(0) {
		t.Error("应保留完整的无符号位掩码")
	}
}
