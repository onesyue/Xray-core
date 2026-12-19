package udp

import (
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

func TestOriginalDestControlDataLength(t *testing.T) {
	for _, tc := range []struct {
		name        string
		level, kind int32
		size        int
	}{
		{"ipv4", syscall.SOL_IP, syscall.IP_RECVORIGDSTADDR, 8},
		{"ipv6", syscall.SOL_IPV6, unix.IPV6_RECVORIGDSTADDR, 24},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := make([]byte, tc.size)
			data[3], data[tc.size-1] = 9, 1
			msg := syscall.SocketControlMessage{Header: syscall.Cmsghdr{Level: tc.level, Type: tc.kind}}
			for n := 0; n <= tc.size; n++ {
				// The backing buffer may contain the next control message.
				msg.Data = data[:n]
				got := retrieveOriginalDestFromControlMessages([]syscall.SocketControlMessage{msg})
				if got.IsValid() != (n == tc.size) || n == tc.size && got.Port != 9 {
					t.Fatalf("unexpected result for %d bytes", n)
				}
			}
		})
	}
}
