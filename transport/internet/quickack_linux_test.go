//go:build linux

package internet

import (
	stdnet "net"
	"testing"

	"golang.org/x/sys/unix"
)

func TestSetTCPQuickAckSetsKernelOptionLinux(t *testing.T) {
	ln, err := stdnet.ListenTCP("tcp4", &stdnet.TCPAddr{IP: stdnet.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("ListenTCP: %v", err)
	}
	defer ln.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		srv, acceptErr := ln.AcceptTCP()
		if acceptErr == nil {
			_ = srv.Close()
		}
	}()

	cli, err := stdnet.DialTCP("tcp4", nil, ln.Addr().(*stdnet.TCPAddr))
	if err != nil {
		t.Fatalf("DialTCP: %v", err)
	}
	defer cli.Close()
	<-done

	SetTCPQuickAck(cli)

	raw, err := cli.SyscallConn()
	if err != nil {
		t.Fatalf("SyscallConn: %v", err)
	}
	var got int
	var sockErr error
	if err := raw.Control(func(fd uintptr) {
		got, sockErr = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_QUICKACK)
	}); err != nil {
		t.Fatalf("raw.Control: %v", err)
	}
	if sockErr != nil {
		t.Fatalf("GetsockoptInt(TCP_QUICKACK): %v", sockErr)
	}
	if got != 1 {
		t.Fatalf("TCP_QUICKACK = %d, want 1", got)
	}
}
