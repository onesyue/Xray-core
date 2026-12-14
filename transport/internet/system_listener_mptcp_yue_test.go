package internet_test

import (
	"context"
	"net"
	"testing"

	"github.com/xtls/xray-core/transport/internet"
)

func TestDefaultListenerDisablesMultipathTCPByDefault(t *testing.T) {
	ln, err := internet.ListenSystem(context.Background(), &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0}, nil)
	if err != nil {
		t.Fatalf("ListenSystem: %v", err)
	}
	defer ln.Close()

	done := make(chan error, 1)
	go func() {
		var d net.Dialer
		d.SetMultipathTCP(true)
		c, derr := d.Dial("tcp", ln.Addr().String())
		if derr == nil {
			_ = c.Close()
		}
		done <- derr
	}()

	srvConn, err := ln.Accept()
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	defer srvConn.Close()
	if derr := <-done; derr != nil {
		t.Fatalf("Dial: %v", derr)
	}

	if tcpConn, ok := srvConn.(*net.TCPConn); ok {
		enabled, err := tcpConn.MultipathTCP()
		if err == nil && enabled {
			t.Fatal("DefaultListener negotiated MultipathTCP when TcpMptcp was unset")
		}
	}
}
