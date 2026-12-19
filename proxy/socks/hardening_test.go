package socks

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
)

func TestMissingSession(t *testing.T) {
	for _, out := range [][]*session.Outbound{nil, {nil}, {{Target: net.Destination{Network: net.Network_TCP}}}} {
		ctx := session.ContextWithOutbounds(context.Background(), out)
		if new(Client).Process(ctx, nil, nil) == nil {
			t.Fatal("accepted missing target")
		}
	}
	if new(Server).Process(context.Background(), net.Network_TCP, nil, nil) == nil {
		t.Fatal("accepted missing inbound")
	}
}

func TestCanceledClient(t *testing.T) {
	dest := net.TCPDestination(net.DomainAddress("test.invalid"), 80)
	ctx, cancel := context.WithCancel(session.ContextWithOutbounds(context.Background(), []*session.Outbound{{Target: dest}}))
	cancel()
	c := &Client{server: protocol.NewServerSpec(dest, nil)}
	if err := c.Process(ctx, &transport.Link{}, nil); !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation must stop before dialing")
	}
}

type packetSink struct {
	calls int
	short bool
	err   error
}

func (w *packetSink) Write(p []byte) (int, error) {
	w.calls++
	if w.short {
		return len(p) - 1, w.err
	}
	return len(p), nil
}

func TestUDPPacketWriteResults(t *testing.T) {
	for _, tc := range []struct {
		short     bool
		err, want error
		calls     int
	}{{true, nil, io.ErrShortWrite, 1}, {true, io.ErrClosedPipe, io.ErrClosedPipe, 1}, {false, nil, nil, 2}} {
		sink := &packetSink{short: tc.short, err: tc.err}
		w := &UDPWriter{Writer: sink, Request: &protocol.RequestHeader{Address: net.DomainAddress("test.invalid"), Port: 80}}
		b, next := buf.New(), buf.New()
		b.Extend(1)
		next.Extend(1)
		err := w.WriteMultiBuffer(buf.MultiBuffer{b, next})
		if !errors.Is(err, tc.want) || sink.calls != tc.calls || b.Available() != 0 || next.Available() != 0 {
			t.Fatal("incorrect datagram write result or buffer ownership")
		}
	}
}

type handshakeConn struct{ net.Conn }

func (handshakeConn) Write(p []byte) (int, error) { return len(p), nil }
func (handshakeConn) RemoteAddr() net.Addr        { return nil }

func TestHandshakeBufferOwnership(t *testing.T) {
	s := &ServerSession{config: &ServerConfig{}, address: net.AnyIP}
	for _, ok := range []bool{false, true} {
		b := buf.New()
		if ok {
			_, _ = b.Write([]byte{socks5Version, 1, authNotRequired, socks5Version, cmdTCPConnect, 0, 3, 1, 'x', 0, 80})
		} else {
			_, _ = b.Write([]byte{socks5Version, 1, authPassword})
		}
		_ = b.WriteByte(42)
		reader := &buf.BufferedReader{Buffer: buf.MultiBuffer{b}}
		_, _, err := s.handshakeBuffered(reader, handshakeConn{})
		if ok {
			if err != nil || reader.Buffer.Len() != 1 || b.Byte(0) != 42 {
				t.Fatal("lost buffered TCP payload")
			}
			buf.ReleaseMulti(reader.Buffer)
		} else if err == nil || len(reader.Buffer) != 0 || b.Available() != 0 {
			t.Fatal("retained read-ahead after handshake failure")
		}
	}
}

func TestLocalAddressRequiredForUDP(t *testing.T) {
	for _, local := range []net.Address{nil, net.DomainAddress("test.invalid"), net.AnyIP} {
		s := &ServerSession{config: &ServerConfig{UdpEnabled: true}, localAddress: local}
		header := []byte{socks5Version, 1, authNotRequired, socks5Version, cmdUDPAssociate, 0, 3, 1, 'x', 0, 0}
		_, udp, err := s.Handshake(buf.FromBytes(header), handshakeConn{})
		if err == nil || udp != nil {
			t.Fatal("incomplete datagram endpoint must fail before listening")
		}
	}
}

type udpPolicy struct{ policy.Manager }

func (udpPolicy) ForLevel(uint32) policy.Session { return policy.SessionDefault() }

type udpControlConn struct {
	handshakeConn
	input io.Reader
}

func (c *udpControlConn) Read(p []byte) (int, error) { return c.input.Read(p) }
func (*udpControlConn) SetDeadline(time.Time) error  { return nil }
func (*udpControlConn) Close() error                 { return nil }

type failingUDPDialer struct {
	internet.Dialer
	udpCtx context.Context
}

func (d *failingUDPDialer) Dial(ctx context.Context, dest net.Destination) (stat.Connection, error) {
	if dest.Network == net.Network_UDP {
		d.udpCtx = ctx
		return nil, io.ErrClosedPipe
	}
	return &udpControlConn{input: bytes.NewReader([]byte{socks5Version, authNotRequired, socks5Version, 0, 0, 3, 1, 'x', 0, 80})}, nil
}

func TestReleaseSessionTimer(t *testing.T) {
	addr := net.DomainAddress("test.invalid")
	ctx := session.ContextWithOutbounds(context.Background(), []*session.Outbound{{Target: net.UDPDestination(addr, 80)}})
	c := &Client{server: protocol.NewServerSpec(net.TCPDestination(addr, 80), nil), policyManager: udpPolicy{}}
	d := new(failingUDPDialer)
	err := c.Process(ctx, &transport.Link{}, d)
	if !errors.Is(err, io.ErrClosedPipe) || d.udpCtx == nil {
		t.Fatal("missing UDP dial failure")
	}
	if d.udpCtx.Err() != context.Canceled {
		t.Fatal("failed UDP dial retained its session context")
	}
}
