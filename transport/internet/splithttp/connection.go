package splithttp

import (
	"io"
	"net"
	"time"

	"github.com/xtls/xray-core/transport/internet/tls/diagnostics"
)

type splitConn struct {
	writer     io.WriteCloser
	reader     io.ReadCloser
	remoteAddr net.Addr
	localAddr  net.Addr
	onClose    func()
	upload     io.Closer
	stream     diagnostics.Stream
}

func (c *splitConn) Write(b []byte) (int, error) {
	return c.writer.Write(b)
}

func (c *splitConn) Read(b []byte) (int, error) {
	n, err := c.reader.Read(b)
	c.stream.Read(&counters, err)
	return n, err
}

func (c *splitConn) Close() error {
	c.stream.Close(&counters)
	if c.onClose != nil {
		c.onClose()
	}

	err := c.writer.Close()
	var readErr error
	if c.reader != nil {
		readErr = c.reader.Close()
	}
	if c.upload != nil {
		c.upload.Close()
	}
	if err != nil {
		return err
	}

	return readErr
}

func (c *splitConn) LocalAddr() net.Addr {
	return c.localAddr
}

func (c *splitConn) RemoteAddr() net.Addr {
	return c.remoteAddr
}

func (c *splitConn) SetDeadline(t time.Time) error {
	// TODO cannot do anything useful
	return nil
}

func (c *splitConn) SetReadDeadline(t time.Time) error {
	// TODO cannot do anything useful
	return nil
}

func (c *splitConn) SetWriteDeadline(t time.Time) error {
	// TODO cannot do anything useful
	return nil
}
