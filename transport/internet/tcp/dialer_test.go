package tcp

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"

	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/finalmask"
	"github.com/xtls/xray-core/transport/internet/headers/noop"
	"github.com/xtls/xray-core/transport/internet/tls"
)

func TestInvalidHeaderBeforeSocketSetup(t *testing.T) {
	for _, tc := range []struct {
		name   string
		header *serial.TypedMessage
	}{
		{"unknown", &serial.TypedMessage{Type: "test.Unknown"}},
		{"truncated", &serial.TypedMessage{Type: serial.GetMessageType(&noop.ConnectionConfig{}), Value: []byte{0x80}}},
		{"packetOnly", serial.ToTypedMessage(&noop.Config{})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dial := func(context.Context, xnet.Destination) (net.Conn, error) {
				t.Error("头部校验失败前不应拨号")
				return nil, net.ErrClosed
			}
			listen := func(context.Context, net.Addr) (net.Listener, error) {
				t.Error("头部校验失败前不应绑定监听器")
				return nil, net.ErrClosed
			}
			settings := &internet.MemoryStreamConfig{
				ProtocolSettings: &Config{HeaderSettings: tc.header},
				FinalMask:        finalmask.NewFinalMask(nil, nil, dial, listen, nil, nil),
			}
			addr := xnet.DomainAddress("test.invalid")
			if c, err := Dial(t.Context(), xnet.TCPDestination(addr, 443), settings); err == nil || c != nil {
				t.Fatal("拨号未拒绝无效头部")
			}
			if l, err := ListenTCP(t.Context(), addr, 0, settings, nil); err == nil || l != nil {
				t.Fatal("监听未拒绝无效头部")
			}
		})
	}
}

// A peer that has sent FIN can still receive the client's handshake.
type halfClosedConn struct{ net.Conn }

func (halfClosedConn) Write(p []byte) (int, error) { return len(p), nil }
func (halfClosedConn) Read([]byte) (int, error)    { return 0, io.EOF }

func TestDialTLSFailureClosesSocket(t *testing.T) {
	for _, tc := range []struct {
		name        string
		fingerprint string
		want        error
	}{
		{"tls/peerFIN", "unsafe", io.EOF},
		{"utls/peerFIN", "chrome", io.EOF},
		{"tls/timeout", "unsafe", os.ErrDeadlineExceeded},
		{"utls/timeout", "chrome", os.ErrDeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, peer := net.Pipe()
			defer raw.Close()
			defer peer.Close()
			dial := func(context.Context, xnet.Destination) (net.Conn, error) {
				if tc.want == io.EOF {
					return halfClosedConn{raw}, nil
				}
				return raw, raw.SetWriteDeadline(time.Unix(1, 0))
			}
			settings := &internet.MemoryStreamConfig{
				ProtocolSettings: &Config{},
				SecuritySettings: &tls.Config{Fingerprint: tc.fingerprint},
				FinalMask:        finalmask.NewFinalMask(nil, nil, dial, nil, nil, nil),
			}
			dest := xnet.TCPDestination(xnet.DomainAddress("test.invalid"), 443)
			c, err := Dial(t.Context(), dest, settings)
			if c != nil || !errors.Is(err, tc.want) {
				t.Fatalf("握手结果不符，错误类型 %T", err)
			}
			if err := peer.SetDeadline(time.Time{}); !errors.Is(err, io.ErrClosedPipe) {
				t.Fatal("握手失败后连接仍然打开")
			}
		})
	}
}

func TestDialHeaderTransfersSocket(t *testing.T) {
	raw, peer := net.Pipe()
	defer raw.Close()
	defer peer.Close()
	dial := func(context.Context, xnet.Destination) (net.Conn, error) { return raw, nil }
	settings := &internet.MemoryStreamConfig{
		ProtocolSettings: &Config{HeaderSettings: serial.ToTypedMessage(&noop.ConnectionConfig{})},
		FinalMask:        finalmask.NewFinalMask(nil, nil, dial, nil, nil, nil),
	}
	dest := xnet.TCPDestination(xnet.DomainAddress("test.invalid"), 443)
	c, err := Dial(t.Context(), dest, settings)
	if err != nil || c != raw || peer.SetDeadline(time.Time{}) != nil {
		t.Fatal("拨号成功后应将可用连接交给调用方")
	}
}
