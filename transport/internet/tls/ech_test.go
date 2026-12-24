package tls

import (
	gotls "crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/miekg/dns"
)

// Short runs exercise the same UDP lookup and concurrent ECH handshakes on
// loopback. The full test uses the public resolver and trace endpoint.
func TestECHDial(t *testing.T) {
	if testing.Short() {
		resolver, server := localECHServers(t)
		roots := x509.NewCertPool()
		roots.AddCert(server.Certificate())
		testECHDial(t, "example.com", resolver, server.URL, roots)
		return
	}
	testECHDial(t, "cloudflare.com", "udp://1.1.1.1", "https://cloudflare.com/cdn-cgi/trace", nil)
}

func localECHServers(t *testing.T) (string, *httptest.Server) {
	t.Helper()
	// Same test key pair as transport/internet/xdrive/client_test.go.
	const configList = "AEH+DQA9AAAgACBziE85FLxJySxZAPRHs8CDCbuz1h76I9pLhctC/kgScAAEAAEAAQAOcHVibGljLmV4YW1wbGUAAA=="
	keySet, err := base64.StdEncoding.DecodeString("ACD2AjC5yuBQ3430geNDLdIRndloCry/DBb9ZeYp0TmeowBB/g0APQAAIAAgc4hPORS8ScksWQD0R7PAgwm7s9Ye+iPaS4XLQv5IEnAABAABAAEADnB1YmxpYy5leGFtcGxlAAA=")
	if err != nil {
		t.Fatal(err)
	}
	keys, err := ConvertToGoECHKeys(keySet)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !r.TLS.ECHAccepted || r.TLS.ServerName != "example.com" {
			t.Errorf("server ECH accepted = %v, inner name = %q", r.TLS.ECHAccepted, r.TLS.ServerName)
		}
	}))
	server.TLS = &gotls.Config{EncryptedClientHelloKeys: keys}
	server.StartTLS()
	t.Cleanup(server.Close)

	record, err := dns.NewRR("encryptedsni.com. 60 IN HTTPS 1 . ech=" + configList)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	resolver := &dns.Server{
		PacketConn: conn,
		Handler: dns.HandlerFunc(func(w dns.ResponseWriter, q *dns.Msg) {
			reply := new(dns.Msg).SetReply(q)
			if len(q.Question) == 1 && q.Question[0].Qtype == dns.TypeHTTPS && q.Question[0].Name == record.Header().Name {
				reply.Answer = []dns.RR{record}
			}
			if err := w.WriteMsg(reply); err != nil {
				t.Error(err)
			}
		}),
	}
	stopped := make(chan error, 1)
	go func() { stopped <- resolver.ActivateAndServe() }()
	t.Cleanup(func() {
		resolver.Shutdown()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	})
	return "udp://" + conn.LocalAddr().String(), server
}

func testECHDial(t *testing.T, name, resolver, endpoint string, roots *x509.CertPool) {
	config := &Config{
		ServerName:    name,
		EchConfigList: "encryptedsni.com+" + resolver,
	}
	key := ECHCacheKey(resolver, "encryptedsni.com", nil)
	defer GlobalECHConfigCache.Delete(key)
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			tlsConfig := config.GetTLSConfig()
			tlsConfig.NextProtos = []string{"http/1.1"}
			if roots != nil {
				tlsConfig.RootCAs = roots
			}
			client := &http.Client{
				Transport: &http.Transport{TLSClientConfig: tlsConfig},
				Timeout:   15 * time.Second,
			}
			defer client.CloseIdleConnections()
			resp, err := client.Get(endpoint)
			if err != nil {
				t.Error(err)
				return
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Error(err)
				return
			}
			if resp.TLS == nil || !resp.TLS.ECHAccepted || (roots == nil && !strings.Contains(string(body), "sni=encrypted")) {
				t.Error("ECH Dial success but SNI is not encrypted")
			}
		})
	}
	wg.Wait()
	cache, ok := GlobalECHConfigCache.Load(key)
	if !ok {
		t.Fatal("ECH config cache not found")
	}
	if !cache.UpdateLock.TryLock() {
		t.Fatal("ECH config cache dead lock detected")
	}
	cache.UpdateLock.Unlock()
	if record := cache.configRecord.Load(); record == nil || len(record.config) == 0 {
		t.Error("ECH config record not found in cache")
	}
}

func TestECHDialFail(t *testing.T) {
	config := &Config{
		ServerName:    "cloudflare.com",
		EchConfigList: "udp://0.0.0.0",
	}
	tlsConfig := config.GetTLSConfig()
	ApplyECH(config, tlsConfig)
	if !slices.Equal(tlsConfig.EncryptedClientHelloConfigList, []byte{1, 1, 4, 5, 1, 4}) {
		t.Error("ECH config should be invalid when query failed", " but got ", tlsConfig.EncryptedClientHelloConfigList)
	}
}
