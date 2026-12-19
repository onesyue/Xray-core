package localdns

import (
	"context"
	"net"
	"net/netip"
	"syscall"
	"testing"

	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/dns"
	"github.com/xtls/xray-core/transport/internet"
)

func TestLookupIPInvalidInput(t *testing.T) {
	lookup := xnet.LookupIP
	t.Cleanup(func() { xnet.LookupIP = lookup })
	xnet.LookupIP = func(string) ([]net.IP, error) {
		t.Error("invalid input reached the system resolver")
		return nil, nil
	}
	for _, tc := range []struct {
		name   string
		client *Client
		host   string
	}{
		{"nil client", nil, "example.invalid"},
		{"empty host", New(), ""},
		{"blank host", New(), " \t "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ips, ttl, err := tc.client.LookupIP(tc.host, dns.IPOption{IPv4Enable: true})
			if ips != nil || ttl != 0 || err == nil {
				t.Fatalf("invalid input returned %v, %d, %v", ips, ttl, err)
			}
			if tc.client != nil {
				if e, ok := err.(*net.DNSError); !ok || !e.IsNotFound {
					t.Fatalf("expected DNS not-found error, got %v", err)
				}
			}
		})
	}
}

func isolateControllers(t *testing.T) {
	t.Helper()
	internet.ControllersLock.Lock()
	saved := internet.Controllers
	internet.Controllers = nil
	internet.ControllersLock.Unlock()
	t.Cleanup(func() {
		internet.ControllersLock.Lock()
		internet.Controllers = saved
		internet.ControllersLock.Unlock()
	})
}

func noopController(string, string, syscall.RawConn) error { return nil }

func TestLookupIPMissingResolver(t *testing.T) {
	isolateControllers(t)
	if err := internet.RegisterDialerController(noopController); err != nil {
		t.Fatal(err)
	}
	var c Client
	ips, ttl, err := c.LookupIP("127.0.0.1", dns.IPOption{IPv4Enable: true})
	if ips != nil || ttl != 0 || err == nil {
		t.Fatal("uninitialized client bypassed registered controllers")
	}
}

func TestLookupIPConcurrentRegistration(t *testing.T) {
	isolateControllers(t)
	c := New()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 16 {
			if err := internet.RegisterDialerController(noopController); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	for range 16 {
		ips, ttl, err := c.LookupIP("127.0.0.1", dns.IPOption{IPv4Enable: true})
		if err != nil || len(ips) != 1 || !ips[0].Equal(net.IPv4(127, 0, 0, 1)) || ttl != dns.DefaultTTL {
			t.Errorf("literal lookup returned %v, %d, %v", ips, ttl, err)
		}
		if err := c.d.Control("udp", "", nil); err != nil {
			t.Error(err)
		}
	}
	<-done
}

func TestSkippedDNSServers(t *testing.T) {
	internet.SkipDNSServers([]netip.Addr{netip.MustParseAddr("203.0.113.53")})
	t.Cleanup(func() { internet.SkipDNSServers(nil) })
	c := New()
	if _, err := c.r.Dial(context.Background(), "udp", "203.0.113.53:53"); err == nil {
		t.Error("a skipped DNS server was dialed")
	}
	conn, err := c.r.Dial(context.Background(), "udp", "127.0.0.1:53")
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
}
