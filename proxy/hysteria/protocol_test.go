package hysteria

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/common/net"
)

type shortWriter struct{}

func (shortWriter) Write(p []byte) (int, error) { return len(p) - 1, nil }

func TestTCPFrameBounds(t *testing.T) {
	require.Error(t, WriteTCPRequest(io.Discard, ""))
	require.Error(t, WriteTCPRequest(io.Discard, strings.Repeat("x", MaxAddressLength+1)))
	require.Error(t, WriteTCPResponse(io.Discard, true, strings.Repeat("x", MaxMessageLength+1)))
	require.ErrorIs(t, WriteTCPRequest(shortWriter{}, "a:1"), io.ErrShortWrite)
	require.ErrorIs(t, WriteTCPResponse(shortWriter{}, true, ""), io.ErrShortWrite)

	var wire bytes.Buffer
	require.NoError(t, WriteTCPRequest(&wire, "[::1]:53"))
	addr, err := ReadTCPRequest(&wire)
	require.NoError(t, err)
	require.Equal(t, "[::1]:53", addr)
	require.NoError(t, WriteTCPResponse(&wire, false, "rejected"))
	ok, msg, err := ReadTCPResponse(&wire)
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, "rejected", msg)

	for _, tc := range []struct {
		name  string
		frame []byte
	}{
		{"truncated varint", []byte{0x40}},
		{"oversize address", []byte{0x48, 1}},
		{"short address", []byte{2, 'a'}},
		{"short padding", []byte{1, 'a', 1}},
		{"oversize padding", []byte{1, 'a', 0x50, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ReadTCPRequest(bytes.NewReader(tc.frame))
			require.Error(t, err)
			_, _, err = ReadTCPResponse(bytes.NewReader(append([]byte{0}, tc.frame...)))
			require.Error(t, err)
		})
	}
	_, _, err = ReadTCPResponse(bytes.NewReader([]byte{2, 0, 0}))
	require.Error(t, err)
}

func TestMalformedDestination(t *testing.T) {
	for _, addr := range []string{":53", "[]:53", "a:0", "a:", "a:65536", "a\x00:80", "bad host:443", "\u3000:53"} {
		t.Run(addr, func(t *testing.T) {
			_, err := parseTarget(net.Network_TCP, addr)
			require.Error(t, err)
		})
	}
}

func TestDefraggerPacketIsolation(t *testing.T) {
	var d Defragger
	feed := func(session uint32, addr string, index uint8, data string) *UDPMessage {
		return d.Feed(&UDPMessage{SessionID: session, PacketID: 1, FragCount: 2, FragID: index, Addr: addr, Data: []byte(data)})
	}
	require.Nil(t, feed(1, "a:1", 0, "a"))
	require.Nil(t, feed(2, "a:1", 1, "b"))
	require.Nil(t, feed(2, "b:2", 0, "c"))
	require.Equal(t, "cd", string(feed(2, "b:2", 1, "d").Data))
	require.Nil(t, feed(2, "b:2", 1, "f"))
	require.Equal(t, "ef", string(feed(2, "b:2", 0, "e").Data))
}
