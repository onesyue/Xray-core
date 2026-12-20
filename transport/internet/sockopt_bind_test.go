//go:build linux || darwin

package internet

import "testing"

func TestOutboundBindPrecedesOptionalErrors(t *testing.T) {
	// Both the optional operation and binding fail on an invalid descriptor.
	// Only a BindError makes the dialer abort the connection.
	const badFD = ^uintptr(0)
	cfg := &SocketConfig{Mark: 1, Tfo: 1}
	err := applyOutboundSocketOptions("tcp4", "", badFD, cfg)
	if _, bind := err.(*BindError); err == nil || bind {
		t.Fatalf("未指定接口时应返回普通选项错误，实际类型为 %T", err)
	}

	cfg.Interface = "test-invalid-iface"
	err = applyOutboundSocketOptions("tcp4", "", badFD, cfg)
	if _, bind := err.(*BindError); !bind {
		t.Fatalf("指定接口时应返回绑定错误，实际类型为 %T", err)
	}
}
