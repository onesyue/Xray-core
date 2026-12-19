package dns

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/common/session"
	"golang.org/x/net/dns/dnsmessage"
)

func TestParseQuery(t *testing.T) {
	// A single A question for a. with an empty EDNS record.
	query := []byte{
		0x12, 0x34, 1, 0, 0, 1, 0, 0, 0, 0, 0, 1,
		1, 'a', 0, 0, 1, 0, 1,
		0, 0, 41, 4, 208, 0, 0, 0, 0, 0, 0,
	}
	id, typ, domain, ok := parseQuery(query)
	require.True(t, ok)
	require.Equal(t, uint16(0x1234), id)
	require.Equal(t, dnsmessage.TypeA, typ)
	require.Equal(t, "a.", domain)

	response := bytes.Clone(query)
	response[2] |= 0x80
	two := append(bytes.Clone(query[:19]), query[12:]...)
	two[5] = 2
	for _, tc := range []struct {
		name   string
		packet []byte
	}{
		{"empty", nil},
		{"short header", query[:11]},
		{"short question", query[:18]},
		{"short additional", query[:len(query)-1]},
		{"response", response},
		{"two questions", two},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, ok := parseQuery(tc.packet)
			require.False(t, ok)
		})
	}
}

func TestProcessMissingOutbound(t *testing.T) {
	require.Error(t, new(Handler).Process(t.Context(), nil, nil))
	ctx := session.ContextWithOutbounds(t.Context(), []*session.Outbound{nil})
	require.Error(t, new(Handler).Process(ctx, nil, nil))
}
