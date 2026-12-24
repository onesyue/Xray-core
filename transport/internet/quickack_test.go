package internet

import (
	stdnet "net"
	"testing"
	"time"

	"github.com/pires/go-proxyproto"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet/stat"
)

type mockNonTCPConn struct{}

func (mockNonTCPConn) Read([]byte) (int, error)         { return 0, nil }
func (mockNonTCPConn) Write([]byte) (int, error)        { return 0, nil }
func (mockNonTCPConn) Close() error                     { return nil }
func (mockNonTCPConn) LocalAddr() net.Addr              { return nil }
func (mockNonTCPConn) RemoteAddr() net.Addr             { return nil }
func (mockNonTCPConn) SetDeadline(time.Time) error      { return nil }
func (mockNonTCPConn) SetReadDeadline(time.Time) error  { return nil }
func (mockNonTCPConn) SetWriteDeadline(time.Time) error { return nil }

type mockUnwrapConn struct {
	net.Conn
}

func (c mockUnwrapConn) Unwrap() net.Conn { return c.Conn }

func TestSetTCPQuickAckSafeNoOpOnNonTCPAndMockConns(t *testing.T) {
	SetTCPQuickAck(nil)
	SetTCPQuickAck(mockNonTCPConn{})

	c1, c2 := stdnet.Pipe()
	defer c1.Close()
	defer c2.Close()
	SetTCPQuickAck(c1)
	SetTCPQuickAck(&stat.CounterConnection{Connection: c2})
	SetTCPQuickAck(mockUnwrapConn{Conn: c1})
}

func TestSetTCPQuickAckOnLoopbackTCPConnAndDecorators(t *testing.T) {
	ln, err := stdnet.ListenTCP("tcp4", &stdnet.TCPAddr{IP: stdnet.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("ListenTCP: %v", err)
	}
	defer ln.Close()

	acceptedCh := make(chan *stdnet.TCPConn, 1)
	go func() {
		conn, acceptErr := ln.AcceptTCP()
		if acceptErr == nil {
			acceptedCh <- conn
		}
		close(acceptedCh)
	}()

	client, err := stdnet.DialTCP("tcp4", nil, ln.Addr().(*stdnet.TCPAddr))
	if err != nil {
		t.Fatalf("DialTCP: %v", err)
	}
	defer client.Close()

	server, ok := <-acceptedCh
	if !ok || server == nil {
		t.Fatal("AcceptTCP failed")
	}
	defer server.Close()

	SetTCPQuickAck(client)
	SetTCPQuickAck(server)
	SetTCPQuickAck(&stat.CounterConnection{Connection: server})
	SetTCPQuickAck(proxyproto.NewConn(server))
	SetTCPQuickAck(mockUnwrapConn{Conn: client})

	if _, err := client.Write([]byte("ping")); err != nil {
		t.Fatalf("client write after SetTCPQuickAck: %v", err)
	}
	var buf [4]byte
	if _, err := server.Read(buf[:]); err != nil {
		t.Fatalf("server read after SetTCPQuickAck: %v", err)
	}
	if string(buf[:]) != "ping" {
		t.Fatalf("got %q, want %q", string(buf[:]), "ping")
	}
}
