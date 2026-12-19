package tls

import (
	"context"
	gotls "crypto/tls"
	"io"
	"net"
	"testing"
)

func TestHandshakeDiagnostics(t *testing.T) {
	SetDiagnosticsEnabled(true)
	defer SetDiagnosticsEnabled(false)
	before := Diagnostics()
	for _, explicit := range []bool{false, true} {
		local, peer := net.Pipe()
		peer.Close()
		server := Server(local, &gotls.Config{}).(*Conn)
		if explicit {
			if server.Handshake() == nil {
				t.Fatal("accepted missing handshake")
			}
		}
		if _, err := server.Read(make([]byte, 1)); err != io.EOF {
			t.Fatal("missing handshake EOF")
		}
		server.Close()
	}
	after := Diagnostics()
	if after.HandshakeEOF-before.HandshakeEOF != 2 || after.EOFCloses != before.EOFCloses {
		t.Fatal("implicit or repeated handshake counted incorrectly")
	}
	local, peer := net.Pipe()
	defer peer.Close()
	client := UClient(local, &gotls.Config{ServerName: "test.invalid"}, GetFingerprint("")).(*UConn)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if client.HandshakeContext(ctx) == nil {
		t.Fatal("canceled handshake succeeded")
	}
	client.Close()
	if Diagnostics().HandshakeCanceled != after.HandshakeCanceled+1 {
		t.Fatal("uTLS cancellation not counted")
	}
}

func TestCertificateFallbackDiagnostics(t *testing.T) {
	SetDiagnosticsEnabled(true)
	defer SetDiagnosticsEnabled(false)
	start := Diagnostics().Fallbacks
	certs := []*gotls.Certificate{testKeyPair(t, "a.invalid"), testKeyPair(t, "b.invalid")}
	if _, err := selectCertificate(certs, true, "c.invalid"); err == nil {
		t.Fatal("unknown name accepted")
	}
	if chosen, err := selectCertificate(certs, false, "b.invalid"); err != nil || chosen != certs[1] {
		t.Fatal("matching certificate changed")
	}
	if Diagnostics().Fallbacks != start {
		t.Fatal("counted a match or refusal")
	}
	if chosen, err := selectCertificate(certs, false, "c.invalid"); err != nil || chosen != certs[0] {
		t.Fatal("certificate fallback changed")
	}
	if Diagnostics().Fallbacks != start+1 {
		t.Fatal("missing fallback")
	}
}
