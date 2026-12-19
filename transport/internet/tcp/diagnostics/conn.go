package diagnostics

import (
	"net"
	"sync"
	"syscall"
)

// Track observes socket I/O. Wrap below protocol layers so TLS and header
// handlers retain their own methods. Disabled calls return the original socket.
func (c *Counters) Track(conn net.Conn) net.Conn {
	if c == nil || conn == nil {
		return conn
	}
	tracked := &trackedConn{Conn: conn, counters: c}
	if pc, ok := conn.(net.PacketConn); ok {
		packet := &trackedPacketConn{trackedConn: tracked, packet: pc}
		if raw, ok := conn.(syscall.Conn); ok {
			return struct {
				*trackedPacketConn
				syscall.Conn
			}{packet, raw}
		}
		return packet
	}
	if tcp, ok := conn.(*net.TCPConn); ok {
		return struct {
			*trackedConn
			tcpSocket
		}{tracked, tcp}
	}
	if raw, ok := conn.(syscall.Conn); ok {
		return struct {
			*trackedConn
			syscall.Conn
		}{tracked, raw}
	}
	return tracked
}

type tcpSocket interface {
	syscall.Conn
	CloseRead() error
	CloseWrite() error
}

type trackedConn struct {
	net.Conn
	counters *Counters
	once     sync.Once
	closeErr error
}

func (c *trackedConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.counters.Error(err)
	return n, err
}

func (c *trackedConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.counters.Error(err)
	return n, err
}

func (c *trackedConn) Close() error {
	c.once.Do(func() {
		c.closeErr = c.Conn.Close()
		c.counters.Close(c.closeErr)
	})
	return c.closeErr
}

type trackedPacketConn struct {
	*trackedConn
	packet net.PacketConn
}

func (c *trackedPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	n, addr, err := c.packet.ReadFrom(p)
	c.counters.Error(err)
	return n, addr, err
}

func (c *trackedPacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	n, err := c.packet.WriteTo(p, addr)
	c.counters.Error(err)
	return n, err
}
