package tls

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/rand"
	gotls "crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miekg/dns"
)

type echResolver func(*http.Request) (*http.Response, error)

func (f echResolver) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func installECHResolver(t *testing.T, f echResolver) string {
	t.Helper()
	server := "https://resolver.invalid/" + t.Name()
	key := ECHCacheKey(server, "", nil)
	clientForECHDOH.Store(key, &http.Client{Transport: f})
	t.Cleanup(func() {
		clientForECHDOH.Delete(key)
		GlobalECHConfigCache.Delete(ECHCacheKey(server, "test.invalid", nil))
	})
	return server
}

// Build an ephemeral X25519 ECHConfig with one HKDF-SHA256/AES-128-GCM suite.
func testECHKey(t *testing.T) (gotls.EncryptedClientHelloKey, []byte) {
	t.Helper()
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal("failed to generate test key")
	}
	vector := func(b []byte) []byte {
		return append(binary.BigEndian.AppendUint16(nil, uint16(len(b))), b...)
	}
	body := append([]byte{1, 0, 0x20}, vector(key.PublicKey().Bytes())...)
	body = append(body, vector([]byte{0, 1, 0, 1})...)
	const public = "outer.invalid"
	body = append(body, 0, byte(len(public)))
	body = append(body, public...)
	body = append(body, 0, 0)
	config := append([]byte{0xfe, 0x0d}, vector(body)...)
	return gotls.EncryptedClientHelloKey{Config: config, PrivateKey: key.Bytes()}, vector(config)
}

func TestECHDial(t *testing.T) {
	key, list := testECHKey(t)
	cert := testKeyPair(t, "test.invalid")
	roots := x509.NewCertPool()
	roots.AddCert(cert.Leaf)
	var queries atomic.Int32
	server := installECHResolver(t, func(req *http.Request) (*http.Response, error) {
		queries.Add(1)
		defer req.Body.Close()
		b, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		var query, reply dns.Msg
		if err := query.Unpack(b); err != nil {
			return nil, err
		}
		reply.SetReply(&query)
		reply.Answer = []dns.RR{&dns.HTTPS{SVCB: dns.SVCB{
			Hdr:      dns.RR_Header{Name: query.Question[0].Name, Rrtype: dns.TypeHTTPS, Class: dns.ClassINET, Ttl: 3600},
			Priority: 1, Target: ".", Value: []dns.SVCBKeyValue{&dns.SVCBECHConfig{ECH: list}},
		}}}
		data, err := reply.Pack()
		if err != nil {
			return nil, err
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(data))}, nil
	})
	config := &Config{ServerName: "test.invalid", EchConfigList: server}
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			cfg := config.GetTLSConfig()
			cfg.RootCAs = roots
			cfg.NextProtos = []string{"http/1.1"}
			local, peer := net.Pipe()
			remote := gotls.Server(peer, &gotls.Config{
				Certificates:             []gotls.Certificate{*cert},
				EncryptedClientHelloKeys: []gotls.EncryptedClientHelloKey{key},
			})
			done := make(chan error, 1)
			go func() {
				err := remote.Handshake()
				peer.Close()
				done <- err
			}()
			client := Client(local, cfg).(*Conn)
			err := client.Handshake()
			local.Close()
			if serverErr := <-done; err != nil || serverErr != nil || !client.ConnectionState().ECHAccepted || !remote.ConnectionState().ECHAccepted {
				t.Error("local encrypted handshake failed")
			}
		})
	}
	wg.Wait()
	cache, ok := GlobalECHConfigCache.Load(ECHCacheKey(server, config.ServerName, nil))
	if !ok || queries.Load() != 1 || !cache.UpdateLock.TryLock() {
		t.Fatal("ECH cache missing, locked or queried more than once")
	}
	defer cache.UpdateLock.Unlock()
	if r := cache.configRecord.Load(); r == nil || !slices.Equal(r.config, list) {
		t.Fatal("invalid cache record")
	}
}

type echBody struct {
	*bytes.Reader
	closed bool
}

func (b *echBody) Close() error { b.closed = true; return nil }

func TestECHDialFail(t *testing.T) {
	for _, status := range []int{http.StatusBadGateway, http.StatusOK} {
		body := &echBody{Reader: bytes.NewReader(make([]byte, dns.MaxMsgSize+2))}
		server := installECHResolver(t, func(req *http.Request) (*http.Response, error) {
			req.Body.Close()
			return &http.Response{StatusCode: status, Body: body}, nil
		})
		config := &Config{EchConfigList: server}
		cfg := &gotls.Config{ServerName: "test.invalid"}
		if err := ApplyECH(config, cfg); err == nil || !slices.Equal(cfg.EncryptedClientHelloConfigList, []byte{1, 1, 4, 5, 1, 4}) {
			t.Fatal("failed query did not fail closed")
		}
		want := dns.MaxMsgSize + 2
		if status == http.StatusOK {
			want = 1
		}
		if !body.closed || body.Len() != want {
			t.Fatal("unexpected response consumption or leak")
		}
	}
}

type echSocket struct {
	net.Conn
	writeErr     error
	read, closed bool
}

func (s *echSocket) Read(b []byte) (int, error) {
	s.read = true
	return copy(b, []byte{1, 2}), nil
}
func (s *echSocket) Write(b []byte) (int, error) {
	if s.writeErr != nil {
		return 0, s.writeErr
	}
	return len(b), nil
}
func (s *echSocket) SetReadDeadline(time.Time) error { return nil }
func (s *echSocket) Close() error                    { s.closed = true; return nil }

func TestECHSocketFailures(t *testing.T) {
	wire := &echSocket{writeErr: io.ErrClosedPipe}
	if _, err := exchangeECHUDP(wire, []byte{1}); err != io.ErrClosedPipe || wire.read {
		t.Fatal("read after failed datagram write")
	}
	if _, err := handshakeECH(context.Background(), wire, "test.invalid"); err == nil || !wire.closed {
		t.Fatal("failed resolver handshake leaked")
	}
	reply, err := exchangeECHUDP(&echSocket{}, []byte{1})
	if err != nil || !bytes.Equal(reply, []byte{1, 2}) {
		t.Fatal("datagram length ignored")
	}
}
