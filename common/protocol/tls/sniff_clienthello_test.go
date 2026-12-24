package tls_test

import (
	"encoding/binary"
	"testing"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/protocol/tls"
)

func clientHello(suites, methods, extensions []byte) []byte {
	// Handshake header, legacy version, random and an empty session ID.
	b := make([]byte, 39)
	b[0], b[4], b[5] = 1, 3, 3
	b = binary.BigEndian.AppendUint16(b, uint16(len(suites)))
	b = append(b, suites...)
	b = append(b, byte(len(methods)))
	b = append(b, methods...)
	b = binary.BigEndian.AppendUint16(b, uint16(len(extensions)))
	b = append(b, extensions...)
	b[3] = byte(len(b) - 4) // All fixtures fit in one length byte.
	return b
}

func serverNameExtension(names ...byte) []byte {
	return append([]byte{0, 0, 0, byte(2 + len(names)), 0, byte(len(names))}, names...)
}

func TestReadClientHelloBoundaries(t *testing.T) {
	suites, methods := []byte{0x13, 1}, []byte{0}
	sni := serverNameExtension(0, 0, 1, 'a')
	hello := func(ext []byte) []byte { return clientHello(suites, methods, ext) }
	change := func(i int, v byte) []byte {
		b := hello(sni)
		b[i] = v
		return b
	}
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"wrong handshake type", change(0, 2)},
		{"short declared length", change(3, 1)},
		{"long declared length", change(1, 1)},
		{"wrong version", change(4, 1)},
		{"oversized session ID", change(38, 33)},
		{"no cipher suites", clientHello(nil, methods, sni)},
		{"odd cipher suites", clientHello([]byte{1}, methods, sni)},
		{"no compression methods", clientHello(suites, nil, sni)},
		{"empty name", hello(serverNameExtension(0, 0, 0))},
		{"truncated name", hello(serverNameExtension(0, 0, 2, 'a'))},
		{"duplicate host", hello(serverNameExtension(0, 0, 1, 'a', 0, 0, 1, 'b'))},
		{"trailing name fragment", hello(serverNameExtension(0, 0, 1, 'a', 1))},
		{"duplicate extension", hello(append(sni, sni...))},
		{"trailing extension fragment", hello(append(sni, 0))},
		{"truncated extension body", hello(append(sni, 0, 1, 0, 1))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var h tls.SniffHeader
			if err := tls.ReadClientHello(tc.data, &h); err == nil || h.Domain() != "" {
				t.Fatalf("got domain %q, err %v", h.Domain(), err)
			}
		})
	}

	var h tls.SniffHeader
	valid := hello(append(sni, 0, 21, 0, 0)) // empty padding after SNI
	for i := range valid {
		if err := tls.ReadClientHello(valid[:i], &h); err != common.ErrNoClue {
			t.Fatalf("prefix of %d bytes returned %v", i, err)
		}
	}
	if err := tls.ReadClientHello(valid, &h); err != nil || h.Domain() != "a" {
		t.Fatalf("got domain %q, err %v", h.Domain(), err)
	}
	partial := hello(serverNameExtension(0, 0, 2, 'b', 0))
	if err := tls.ReadClientHello(partial, &h); err != protocol.ErrProtoNeedMoreData || h.Domain() != "a" {
		t.Fatalf("partial name changed result to %q, err %v", h.Domain(), err)
	}
}

func FuzzReadClientHello(f *testing.F) {
	f.Add([]byte{})
	f.Add(clientHello([]byte{0x13, 1}, []byte{0}, serverNameExtension(0, 0, 1, 'a')))
	f.Add(clientHello(nil, nil, nil))
	f.Fuzz(func(t *testing.T, data []byte) {
		var h tls.SniffHeader
		err := tls.ReadClientHello(data, &h)
		if (err == nil) != (h.Domain() != "") {
			t.Fatal("only a complete ClientHello may publish a nonempty name")
		}
		if len(data) > 65535 {
			return
		}
		record := binary.BigEndian.AppendUint16([]byte{22, 3, 3}, uint16(len(data)))
		got, recordErr := tls.SniffTLS(append(record, data...))
		if recordErr != err || (err != nil && got != nil) || (err == nil && (got == nil || got.Domain() != h.Domain())) {
			t.Fatal("record and handshake parsing disagree")
		}
	})
}
