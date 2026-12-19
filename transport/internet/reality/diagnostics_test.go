package reality

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"testing"

	goreality "github.com/xtls/reality"
)

func TestServerDialErrorReturnsNoConnection(t *testing.T) {
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	config := &goreality.Config{
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			return nil, io.ErrClosedPipe
		},
	}
	want := ReadHandshakeStats()
	want.ServerFailures++
	got, err := Server(conn, config)
	if ReadHandshakeStats() != want {
		t.Fatal("dial failure was misclassified")
	}
	if err == nil || got != nil {
		t.Fatal("failed handshake returned a usable-looking connection")
	}
}

// Exercise the actual error contract of the pinned dependency. The destination
// accepts one ClientHello and closes. No sockets or certificates are needed.
func TestServerRejectionStats(t *testing.T) {
	const name = "example.invalid"
	for _, tc := range []struct {
		label   string
		allowed bool
	}{
		{"name", false},
		{"authentication", true},
	} {
		t.Run(tc.label, func(t *testing.T) {
			conn, peer := net.Pipe()
			target, dest := net.Pipe()
			config := &goreality.Config{
				ServerNames: map[string]bool{name: tc.allowed},
				DialContext: func(context.Context, string, string) (net.Conn, error) {
					return target, nil
				},
			}
			var wg sync.WaitGroup
			wg.Go(func() {
				defer peer.Close()
				client := tls.Client(peer, &tls.Config{ServerName: name, MinVersion: tls.VersionTLS13})
				_ = client.Handshake()
			})
			wg.Go(func() {
				defer dest.Close()
				var header [5]byte
				if _, err := io.ReadFull(dest, header[:]); err == nil {
					_, _ = io.CopyN(io.Discard, dest, int64(binary.BigEndian.Uint16(header[3:])))
				}
			})
			want := ReadHandshakeStats()
			want.ServerFailures++
			if tc.allowed {
				want.AuthRejections++
			} else {
				want.ServerNameRejections++
			}
			got, err := ServerContext(context.Background(), conn, config)
			wg.Wait()
			if err == nil || got != nil || ReadHandshakeStats() != want {
				t.Fatalf("unexpected server outcome, counters %+v", ReadHandshakeStats())
			}
		})
	}
}

func TestServerFailureIgnoresEmbeddedReasons(t *testing.T) {
	const auth = "authentication failed or validation criteria not met"
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	addr := conn.RemoteAddr()
	prefix := "REALITY: processed invalid connection from " + addr.String() + ": "
	want := ReadHandshakeStats()
	for _, msg := range []string{
		"REALITY: failed to dial dest: " + prefix + auth,
		prefix + "failed to read client hello: server name mismatch: ",
		prefix + auth + " extra",
		"REALITY: processed invalid connection from other: " + auth,
	} {
		recordServerFailure(addr, errors.New(msg))
		want.ServerFailures++
	}
	recordServerFailure(addr, errors.New(prefix+"server name mismatch: "+auth))
	want.ServerFailures++
	want.ServerNameRejections++
	if ReadHandshakeStats() != want {
		t.Fatal("embedded reason text affected classification")
	}
}

func TestClientHandshakeStatsConcurrent(t *testing.T) {
	const n = 64
	want := ReadHandshakeStats()
	want.ClientFailures += n
	want.ClientFallbacks += n
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			recordClientHandshake(nil, true)
			recordClientHandshake(nil, false)
			recordClientHandshake(io.EOF, false)
			_ = ReadHandshakeStats()
		})
	}
	wg.Wait()
	if ReadHandshakeStats() != want {
		t.Fatal("client failure or fallback count is incorrect")
	}
}

func TestConfigValidatorChecksAreSeparate(t *testing.T) {
	const name = "example.invalid"
	server := &goreality.Config{
		ServerNames: map[string]bool{name: true},
		ShortIds:    map[[8]byte]bool{{}: true},
	}
	before := ReadHandshakeStats()
	var v ConfigValidator
	if v.Check(nil, name, [8]byte{}) == nil || v.Stats() != (ValidatorStats{}) {
		t.Fatal("missing server misclassified")
	}
	const n = 64
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			if v.Check(server, name, [8]byte{}) != nil ||
				v.Check(server, "other.invalid", [8]byte{1}) == nil ||
				v.Check(server, name, [8]byte{1}) == nil {
				t.Error("unexpected local validation result")
			}
			_ = v.Stats()
		})
	}
	wg.Wait()
	if v.Stats() != (ValidatorStats{ServerNameRejections: n, ShortIDRejections: n}) || ReadHandshakeStats() != before {
		t.Fatal("local and live validation counts must stay separate")
	}
}
