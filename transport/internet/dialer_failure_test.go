package internet_test

import (
	"context"
	"io"
	stdnet "net"
	"sync/atomic"
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/finalmask"
	"github.com/xtls/xray-core/transport/internet/httpupgrade"
	"github.com/xtls/xray-core/transport/internet/reality"
	"github.com/xtls/xray-core/transport/internet/tcp"
	"github.com/xtls/xray-core/transport/internet/tls"
	"github.com/xtls/xray-core/transport/internet/websocket"
)

func TestInvalidTCPSettingsBeforeSocket(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config any
	}{
		{"missing", nil},
		{"typed nil", (*tcp.Config)(nil)},
		{"wrong protocol", &websocket.Config{}},
		{"unknown header", &tcp.Config{HeaderSettings: &serial.TypedMessage{Type: "unknown.Header"}}},
		{"not an authenticator", &tcp.Config{HeaderSettings: serial.ToTypedMessage(&serial.TypedMessage{})}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			settings := &internet.MemoryStreamConfig{
				ProtocolSettings: tc.config,
				FinalMask: finalmask.NewFinalMask(nil, nil, func(context.Context, net.Destination) (net.Conn, error) {
					t.Error("dialed with invalid settings")
					return nil, io.ErrClosedPipe
				}, func(context.Context, net.Addr) (net.Listener, error) {
					t.Error("listened with invalid settings")
					return nil, io.ErrClosedPipe
				}, nil, nil),
			}
			if _, err := tcp.Dial(t.Context(), net.TCPDestination(net.LocalHostIP, 443), settings); err == nil {
				t.Error("Dial accepted invalid TCP settings")
			}
			if _, err := tcp.ListenTCP(t.Context(), net.LocalHostIP, 443, settings, nil); err == nil {
				t.Error("ListenTCP accepted invalid TCP settings")
			}
		})
	}
}

type trackedDialConn struct {
	net.Conn
	closed atomic.Bool
}

func (c *trackedDialConn) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}

// Simulate a peer that accepts the request and closes before replying.
type noReplyConn struct{ *trackedDialConn }

func (c noReplyConn) Write(b []byte) (int, error) { return len(b), nil }

func TestDialClosesConnOnSetupFailure(t *testing.T) {
	for _, tc := range []struct {
		name, protocol   string
		config, security any
		acceptWrite      bool
	}{
		{"TLS", "tcp", &tcp.Config{}, &tls.Config{Fingerprint: "unsafe"}, false},
		{"uTLS", "tcp", &tcp.Config{}, &tls.Config{Fingerprint: "chrome"}, false},
		{"REALITY setup", "tcp", &tcp.Config{}, &reality.Config{Fingerprint: "invalid"}, false},
		{"WebSocket handshake", "websocket", &websocket.Config{}, &tls.Config{Fingerprint: "chrome"}, false},
		{"HTTPUpgrade handshake", "httpupgrade", &httpupgrade.Config{}, &tls.Config{Fingerprint: "chrome"}, false},
		{"HTTPUpgrade request", "httpupgrade", &httpupgrade.Config{}, nil, false},
		{"HTTPUpgrade response", "httpupgrade", &httpupgrade.Config{}, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, peer := stdnet.Pipe()
			defer raw.Close()
			peer.Close()
			tracked := &trackedDialConn{Conn: raw}
			settings := &internet.MemoryStreamConfig{
				ProtocolName: tc.protocol, ProtocolSettings: tc.config, SecuritySettings: tc.security,
				FinalMask: finalmask.NewFinalMask(nil, nil, func(context.Context, net.Destination) (net.Conn, error) {
					if tc.acceptWrite {
						return noReplyConn{tracked}, nil
					}
					return tracked, nil
				}, nil, nil, nil),
			}
			if conn, err := internet.Dial(t.Context(), net.TCPDestination(net.DomainAddress("example.invalid"), 443), settings); err == nil {
				conn.Close()
				t.Fatal("dial succeeded with closed peer")
			}
			if !tracked.closed.Load() {
				t.Error("dial failed without closing the local connection")
			}
		})
	}
}
