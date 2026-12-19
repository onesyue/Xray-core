package httpupgrade

import (
	"bufio"
	"net"
	"sync"

	"github.com/xtls/xray-core/transport/internet/tls/diagnostics"
)

type readState struct {
	mu       sync.Mutex
	buffered *bufio.Reader
	stream   diagnostics.Stream
}

// Drain only the prefetched bytes. The server's header limit must never
// apply to the rest of the upgraded stream.
func (r *readState) read(conn net.Conn, b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	var n int
	var err error
	if r.buffered != nil && r.buffered.Buffered() > 0 {
		n, err = r.buffered.Read(b)
	} else {
		r.buffered = nil
		n, err = conn.Read(b)
	}
	r.stream.Read(&counters, err)
	return n, err
}

type connection struct {
	net.Conn
	readState
	remoteAddr net.Addr
}

func (c *connection) Read(b []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.read(c.Conn, b)
}

func (c *connection) Close() error {
	c.stream.Close(&counters)
	return c.Conn.Close()
}

func (c *connection) RemoteAddr() net.Addr {
	return c.remoteAddr
}
