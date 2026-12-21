//go:build linux

package internet

import (
	"syscall"

	"github.com/pires/go-proxyproto"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet/finalmask"
	"github.com/xtls/xray-core/transport/internet/stat"
	"golang.org/x/sys/unix"
)

type syscallConnProvider interface {
	SyscallConn() (syscall.RawConn, error)
}

func enableTCPQuickAckFD(fd uintptr) {
	_ = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_QUICKACK, 1)
}

// SetTCPQuickAck re-arms Linux TCP_QUICKACK best-effort without wrapping conn
// or disturbing raw *net.TCPConn unwrapping for splice(2).
func SetTCPQuickAck(conn net.Conn) {
	for range 16 {
		if conn == nil {
			return
		}
		switch c := conn.(type) {
		case *net.TCPConn:
			raw, err := c.SyscallConn()
			if err != nil || raw == nil {
				return
			}
			_ = raw.Control(enableTCPQuickAckFD)
			return
		case *net.UDPConn, *net.UnixConn, *UnixConnWrapper, *net.PacketConnWrapper:
			return
		case *stat.CounterConnection:
			conn = c.Connection
			continue
		case *proxyproto.Conn:
			conn = c.Raw()
			continue
		}
		if unwrapped := finalmask.UnwrapTcpMask(conn); unwrapped != conn {
			conn = unwrapped
			continue
		}
		if sc, ok := conn.(syscallConnProvider); ok {
			raw, err := sc.SyscallConn()
			if err != nil || raw == nil {
				return
			}
			_ = raw.Control(enableTCPQuickAckFD)
			return
		}
		switch u := conn.(type) {
		case interface{ Unwrap() net.Conn }:
			conn = u.Unwrap()
		case interface{ NetConn() net.Conn }:
			conn = u.NetConn()
		case interface{ Raw() net.Conn }:
			conn = u.Raw()
		default:
			return
		}
	}
}
