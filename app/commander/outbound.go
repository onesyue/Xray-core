package commander

import (
	"context"
	"sync"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/net/cnc"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/signal/done"
	"github.com/xtls/xray-core/transport"
)

// OutboundListener is a net.Listener for listening gRPC connections.
type OutboundListener struct {
	access sync.Mutex
	buffer chan net.Conn
	done   *done.Instance
}

func (l *OutboundListener) add(conn net.Conn) {
	if conn == nil {
		return
	}
	// Serialize the closed check and enqueue with Close. A select between
	// done and a writable buffer could enqueue after the final drain.
	l.access.Lock()
	if l.done != nil && !l.done.Done() {
		select {
		case l.buffer <- conn:
			l.access.Unlock()
			return
		default:
		}
	}
	l.access.Unlock()
	conn.Close()
}

// Accept implements net.Listener.
func (l *OutboundListener) Accept() (net.Conn, error) {
	if l.done == nil || l.done.Done() {
		return nil, errors.New("监听器已关闭")
	}
	select {
	case <-l.done.Wait():
		return nil, errors.New("监听器已关闭")
	case c := <-l.buffer:
		return c, nil
	}
}

// Close implements net.Listener.
func (l *OutboundListener) Close() error {
	l.access.Lock()
	if l.done == nil || l.done.Done() {
		l.access.Unlock()
		return nil
	}
	common.Must(l.done.Close())
	l.access.Unlock()
	for {
		select {
		case c := <-l.buffer:
			c.Close()
		default:
			return nil
		}
	}
}

// Addr implements net.Listener.
func (l *OutboundListener) Addr() net.Addr {
	return &net.TCPAddr{
		IP:   net.IP{0, 0, 0, 0},
		Port: 0,
	}
}

// Outbound is a outbound.Handler that handles gRPC connections.
type Outbound struct {
	tag      string
	listener *OutboundListener
	access   sync.RWMutex
	closed   bool
}

// Dispatch implements outbound.Handler.
func (co *Outbound) Dispatch(ctx context.Context, link *transport.Link) {
	if link == nil {
		return
	}
	co.access.RLock()
	if co.closed || co.listener == nil {
		co.access.RUnlock()
		common.Interrupt(link.Reader)
		common.Interrupt(link.Writer)
		return
	}

	closeSignal := done.New()
	c := cnc.NewConnection(cnc.ConnectionInputMulti(link.Writer), cnc.ConnectionOutputMulti(link.Reader), cnc.ConnectionOnClose(closeSignal))
	co.access.RUnlock()
	co.listener.add(c)
	<-closeSignal.Wait()
}

// Tag implements outbound.Handler.
func (co *Outbound) Tag() string {
	return co.tag
}

// Start implements common.Runnable.
func (co *Outbound) Start() error {
	co.access.Lock()
	co.closed = false
	co.access.Unlock()
	return nil
}

// Close implements common.Closable.
func (co *Outbound) Close() error {
	co.access.Lock()
	co.closed = true
	co.access.Unlock()
	if co.listener == nil {
		return nil
	}
	return co.listener.Close()
}

// SenderSettings implements outbound.Handler.
func (co *Outbound) SenderSettings() *serial.TypedMessage {
	return nil
}

// ProxySettings implements outbound.Handler.
func (co *Outbound) ProxySettings() *serial.TypedMessage {
	return nil
}
