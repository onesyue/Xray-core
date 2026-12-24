package splithttp

import (
	"context"
	"io"
	stdnet "net"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/finalmask"
	"github.com/xtls/xray-core/transport/internet/tls"
)

func TestFailedUploadHandshakeClosesConn(t *testing.T) {
	raw, peer := stdnet.Pipe()
	defer raw.Close()
	defer peer.Close()
	// Fail the ClientHello write without closing the peer.
	raw.SetWriteDeadline(time.Now())
	settings := &internet.MemoryStreamConfig{
		ProtocolSettings: &Config{},
		SecuritySettings: &tls.Config{Fingerprint: "chrome"},
		FinalMask: finalmask.NewFinalMask(nil, nil, func(context.Context, net.Destination) (net.Conn, error) {
			return raw, nil
		}, nil, nil, nil),
	}
	client := createHTTPClient(net.TCPDestination(net.DomainAddress("example.invalid"), 443), settings).(*DefaultDialerClient)
	defer client.Close()
	if _, err := client.dialUploadConn(t.Context()); err == nil {
		t.Fatal("handshake succeeded with expired write deadline")
	}
	peer.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := peer.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("peer read = %v, want EOF", err)
	}
}
