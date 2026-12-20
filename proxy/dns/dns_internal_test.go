package dns

import (
	"bytes"
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	dnsproto "github.com/xtls/xray-core/common/protocol/dns"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/dns"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/pipe"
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
	for _, target := range []net.Destination{net.TCPDestination(nil, 53), net.UDPDestination(net.DomainAddress(""), 53), net.UDPDestination(net.LocalHostIP, 0)} {
		ob := &session.Outbound{Target: target}
		ctx := session.ContextWithOutbounds(t.Context(), []*session.Outbound{ob})
		require.Error(t, new(Handler).Process(ctx, nil, nil))
		require.Empty(t, ob.Name)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, new(Handler).Process(ctx, nil, nil), context.Canceled)
}

type lookupClient struct {
	dns.Client
	lookup func() ([]net.IP, uint32, error)
}

func (c lookupClient) LookupIP(string, dns.IPOption) ([]net.IP, uint32, error) {
	return c.lookup()
}

func queryPacket(t *testing.T, typ dnsmessage.Type) *buf.Buffer {
	t.Helper()
	m := dnsmessage.Message{Questions: []dnsmessage.Question{{
		Name: dnsmessage.MustNewName("private.example."), Type: typ, Class: dnsmessage.ClassINET,
	}}}
	b, err := m.Pack()
	require.NoError(t, err)
	return buf.FromBytes(b)
}

func TestCancelDuringLookup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started, resume := make(chan struct{}), make(chan struct{})
		h := &Handler{timeout: time.Minute, client: lookupClient{lookup: func() ([]net.IP, uint32, error) {
			close(started)
			<-resume
			return []net.IP{net.IP{127, 0, 0, 1}}, 1, nil
		}}}
		ob := &session.Outbound{Target: net.UDPDestination(net.LocalHostIP, 53)}
		ctx, cancel := context.WithCancel(session.ContextWithOutbounds(t.Context(), []*session.Outbound{ob}))
		r, w := pipe.New()
		defer func() { _ = w.Close() }()
		var replies bytes.Buffer
		done := make(chan error, 1)
		go func() { done <- h.Process(ctx, &transport.Link{Reader: r, Writer: buf.NewWriter(&replies)}, nil) }()
		require.NoError(t, w.WriteMultiBuffer(buf.MultiBuffer{queryPacket(t, dnsmessage.TypeA)}))
		<-started
		cancel()
		require.Error(t, <-done)
		close(resume)
		synctest.Wait()
		require.Zero(t, replies.Len())
	})
}

func TestOversizedLookup(t *testing.T) {
	for _, count := range []int{520, 65536} {
		h := &Handler{client: lookupClient{lookup: func() ([]net.IP, uint32, error) {
			ips := make([]net.IP, count)
			for i := range ips {
				ips[i] = net.IP{127, 0, 0, 1}
			}
			return ips, 1, nil
		}}}
		var replies bytes.Buffer
		writer := &dnsproto.UDPWriter{Writer: buf.NewWriter(&replies)}
		h.handleIPQuery(t.Context(), 1, dnsmessage.TypeA, "a.", writer, nil)
		require.Zero(t, replies.Len())
	}
}
