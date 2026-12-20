package dns

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/xtls/xray-core/features/dns"
)

func checkDoH(t *testing.T, opt dns.IPOption, checkCache bool) {
	t.Helper()
	up := new(loopbackDNS)
	fixture := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 || r.Method != http.MethodPost || r.URL.Path != "/dns-query" ||
			r.Header.Get("Content-Type") != "application/dns-message" || r.Header.Get("Accept") != "application/dns-message" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		query, err := io.ReadAll(io.LimitReader(r.Body, 65535))
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		answer, err := up.reply(query)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/dns-message")
		_, _ = w.Write(answer)
	}))
	fixture.EnableHTTP2 = true
	fixture.StartTLS()
	defer fixture.Close()
	endpoint, err := url.Parse(fixture.URL + "/dns-query")
	if err != nil {
		t.Fatal("invalid HTTPS fixture")
	}
	s := NewDoHNameServer(endpoint, nil, false, false, false, 0, nil)
	defer s.cacheController.cacheCleanup.Close()
	s.httpClient = fixture.Client()
	up.check(t, s, opt, 5*time.Second, checkCache)
}

func TestDOHNameServer(t *testing.T) {
	checkDoH(t, dns.IPOption{IPv4Enable: true, IPv6Enable: true}, false)
}

func TestDOHNameServerWithCache(t *testing.T) {
	checkDoH(t, dns.IPOption{IPv4Enable: true, IPv6Enable: true}, true)
}

func TestDOHNameServerWithIPv4Override(t *testing.T) {
	checkDoH(t, dns.IPOption{IPv4Enable: true}, false)
}

func TestDOHNameServerWithIPv6Override(t *testing.T) {
	checkDoH(t, dns.IPOption{IPv6Enable: true}, false)
}
