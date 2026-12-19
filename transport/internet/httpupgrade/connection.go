package httpupgrade

import "net"

type connection struct {
	*ConnRF
	remoteAddr net.Addr
}

func newConnection(conn net.Conn, remoteAddr net.Addr, prefix []byte) *connection {
	return &connection{
		ConnRF:     &ConnRF{Conn: conn, prefix: prefix},
		remoteAddr: remoteAddr,
	}
}

func (c *connection) RemoteAddr() net.Addr {
	return c.remoteAddr
}
