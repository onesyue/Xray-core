package dns

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/apernet/quic-go"
	"github.com/xtls/xray-core/features/dns"
)

func checkQUIC(t *testing.T, opt dns.IPOption, checkCache bool) {
	t.Helper()
	// Trust only the fixture certificate, without changing the resolver's
	// system roots or disabling hostname or chain verification.
	fixture := httptest.NewTLSServer(nil)
	cert := fixture.Certificate()
	identity := fixture.TLS.Certificates
	fixture.Close()
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	ln, err := quic.ListenAddr("localhost:0", &tls.Config{
		Certificates: identity, NextProtos: []string{NextProtoDQ},
	}, nil)
	if err != nil {
		t.Fatal("cannot start QUIC fixture")
	}
	up := new(loopbackDNS)
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := ln.Accept(t.Context())
		if err != nil {
			return
		}
		defer conn.CloseWithError(0, "")
		for {
			stream, err := conn.AcceptStream(t.Context())
			if err != nil {
				return
			}
			up.serveFrame(stream)
		}
	}()
	t.Cleanup(func() { ln.Close(); <-done })
	s, err := NewQUICNameServer(&url.URL{Scheme: "quic", Host: "resolver.test"}, false, false, 0, nil)
	if err != nil {
		t.Fatal("cannot initialize QUIC resolver")
	}
	defer s.cacheController.cacheCleanup.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	s.connection, err = quic.DialAddr(ctx, ln.Addr().String(), &tls.Config{
		RootCAs: roots, ServerName: cert.DNSNames[0], NextProtos: []string{NextProtoDQ},
	}, nil)
	if err != nil {
		t.Fatal("cannot verify QUIC fixture")
	}
	defer s.connection.CloseWithError(0, "")
	up.check(t, s, opt, 2*time.Second, checkCache)
}

func TestQUICNameServer(t *testing.T) {
	checkQUIC(t, dns.IPOption{IPv4Enable: true, IPv6Enable: true}, true)
}

func TestQUICNameServerWithIPv4Override(t *testing.T) {
	checkQUIC(t, dns.IPOption{IPv4Enable: true}, false)
}

func TestQUICNameServerWithIPv6Override(t *testing.T) {
	checkQUIC(t, dns.IPOption{IPv6Enable: true}, false)
}
