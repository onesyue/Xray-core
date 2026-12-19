package dns

import (
	"net"
	"net/url"
	"testing"
	"time"

	"github.com/xtls/xray-core/features/dns"
)

func checkTCP(t *testing.T, opt dns.IPOption, checkCache bool) {
	t.Helper()
	ln, err := net.Listen("tcp4", "localhost:0")
	if err != nil {
		t.Fatal("cannot start TCP fixture")
	}
	up := new(loopbackDNS)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			up.serveFrame(conn)
		}
	}()
	t.Cleanup(func() { ln.Close(); <-done })
	_, port, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatal("invalid listener")
	}
	s, err := NewTCPLocalNameServer(&url.URL{Scheme: "tcp+local", Host: net.JoinHostPort("localhost", port)}, false, false, 0, nil)
	if err != nil {
		t.Fatal("cannot initialize TCP resolver")
	}
	defer s.cacheController.cacheCleanup.Close()
	up.check(t, s, opt, 5*time.Second, checkCache)
}

func TestTCPLocalNameServer(t *testing.T) {
	checkTCP(t, dns.IPOption{IPv4Enable: true, IPv6Enable: true}, false)
}

func TestTCPLocalNameServerWithCache(t *testing.T) {
	checkTCP(t, dns.IPOption{IPv4Enable: true, IPv6Enable: true}, true)
}

func TestTCPLocalNameServerWithIPv4Override(t *testing.T) {
	checkTCP(t, dns.IPOption{IPv4Enable: true}, false)
}

func TestTCPLocalNameServerWithIPv6Override(t *testing.T) {
	checkTCP(t, dns.IPOption{IPv6Enable: true}, false)
}
