package websocket

import (
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/transport/internet/tcp/diagnostics"
)

var _ buf.Writer = (*connection)(nil)

// connection is a wrapper for net.Conn over WebSocket connection.
// remoteAddr is used to pass "virtual" remote IP addresses in X-Forwarded-For.
// so we shouldn't directly read it form conn.
type connection struct {
	conn            *websocket.Conn
	reader          io.Reader
	remoteAddr      net.Addr
	counters        *diagnostics.Counters
	readMu, writeMu sync.Mutex
	writeDeadline   atomic.Pointer[time.Time]
	stopHeartbeat   chan struct{}
	closeOnce       sync.Once
	closeErr        error
}

func NewConnection(conn *websocket.Conn, remoteAddr net.Addr, extraReader io.Reader, heartbeatPeriod uint32) *connection {
	return newConnection(conn, remoteAddr, extraReader, heartbeatPeriod, nil)
}

func newConnection(conn *websocket.Conn, remoteAddr net.Addr, extraReader io.Reader, heartbeatPeriod uint32, counters *diagnostics.Counters) *connection {
	c := &connection{conn: conn, remoteAddr: remoteAddr, reader: extraReader, counters: counters}
	if heartbeatPeriod != 0 {
		c.stopHeartbeat = make(chan struct{})
		go c.heartbeat(time.Duration(heartbeatPeriod) * time.Second)
	}
	return c
}

func (c *connection) heartbeat(period time.Duration) {
	timer := time.NewTimer(period)
	defer timer.Stop()
	for {
		select {
		case <-c.stopHeartbeat:
			return
		case <-timer.C:
			if err := c.conn.WriteControl(websocket.PingMessage, nil, time.Time{}); err != nil {
				c.counters.Error(err)
				return
			}
			timer.Reset(period)
		}
	}
}

// Read implements net.Conn.Read()
func (c *connection) Read(b []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	for {
		reader, err := c.getReader()
		if err != nil {
			c.counters.Error(err)
			return 0, err
		}

		nBytes, err := reader.Read(b)
		if errors.Cause(err) == io.EOF {
			c.reader = nil
			if nBytes > 0 {
				return nBytes, nil
			}
			continue
		}
		c.counters.Error(err)
		return nBytes, err
	}
}

func (c *connection) getReader() (io.Reader, error) {
	if c.reader != nil {
		return c.reader, nil
	}

	_, reader, err := c.conn.NextReader()
	if err != nil {
		return nil, err
	}
	c.reader = reader
	return reader, nil
}

// Write implements io.Writer.
func (c *connection) Write(b []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if t := c.writeDeadline.Load(); t != nil {
		c.conn.SetWriteDeadline(*t)
	}
	if err := c.conn.WriteMessage(websocket.BinaryMessage, b); err != nil {
		c.counters.Error(err)
		return 0, err
	}
	return len(b), nil
}

func (c *connection) WriteMultiBuffer(mb buf.MultiBuffer) error {
	mb = buf.Compact(mb)
	mb, err := buf.WriteMultiBuffer(c, mb)
	buf.ReleaseMulti(mb)
	return err
}

func (c *connection) Close() error {
	c.closeOnce.Do(func() {
		if c.stopHeartbeat != nil {
			close(c.stopHeartbeat)
		}
		c.closeErr = c.close()
		c.counters.Close(nil)
	})
	return c.closeErr
}

func (c *connection) close() error {
	var errs []interface{}
	if err := c.conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second*5)); err != nil {
		c.counters.Error(err)
		errs = append(errs, err)
	}
	if err := c.conn.Close(); err != nil {
		c.counters.Error(err)
		errs = append(errs, err)
	}
	if len(errs) > 0 {
		return errors.New("failed to close connection").Base(errors.New(serial.Concat(errs...)))
	}
	return nil
}

func (c *connection) LocalAddr() net.Addr {
	return c.conn.LocalAddr()
}

func (c *connection) RemoteAddr() net.Addr {
	return c.remoteAddr
}

func (c *connection) SetDeadline(t time.Time) error {
	if err := c.SetReadDeadline(t); err != nil {
		return err
	}
	return c.SetWriteDeadline(t)
}

func (c *connection) SetReadDeadline(t time.Time) error {
	return c.conn.SetReadDeadline(t)
}

func (c *connection) SetWriteDeadline(t time.Time) error {
	// Gorilla's deadline field belongs to its single writer. Interrupt a
	// pending write on the socket without waiting behind that writer.
	c.writeDeadline.Store(&t)
	return c.conn.UnderlyingConn().SetWriteDeadline(t)
}
