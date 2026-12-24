package internet

import (
	"testing"

	"golang.org/x/sys/unix"
)

func TestOutboundKeepAliveOptions(t *testing.T) {
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)

	cfg := &SocketConfig{TcpKeepAliveIdle: 37, TcpKeepAliveInterval: 11}
	if err := applyOutboundSocketOptions("tcp4", "", uintptr(fd), cfg); err != nil {
		t.Fatal(err)
	}
	for option, want := range map[int]int{
		unix.TCP_KEEPALIVE: 37,
		sysTCP_KEEPINTVL:   11,
	} {
		value, err := unix.GetsockoptInt(fd, unix.IPPROTO_TCP, option)
		if err != nil || value != want {
			t.Errorf("保活选项 %d 得到 %d，预期 %d，错误为 %v", option, value, want, err)
		}
	}
}
