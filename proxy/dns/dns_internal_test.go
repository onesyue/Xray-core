package dns

import (
	"bytes"
	"context"
	"errors"
	"io"
	stdnet "net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/app/dispatcher"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	dnsproto "github.com/xtls/xray-core/common/protocol/dns"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/dns"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
	"github.com/xtls/xray-core/transport/pipe"
	"golang.org/x/net/dns/dnsmessage"
)

func TestMissingConfigBeforeFeatureResolution(t *testing.T) {
	obj, err := core.CreateObject(new(core.Instance), (*Config)(nil))
	require.Error(t, err)
	require.Nil(t, obj)
}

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

type ownLinkProbe struct {
	inbound *session.Inbound
	err     error
}

func (p *ownLinkProbe) IsOwnLink(ctx context.Context) bool {
	p.inbound, p.err = session.InboundFromContext(ctx), ctx.Err()
	return true
}

func TestTimeoutOnlyPreservesOwnLink(t *testing.T) {
	probe := new(ownLinkProbe)
	h := &Handler{timeout: time.Minute, ownLinkVerifier: probe}
	ob := &session.Outbound{Target: net.UDPDestination(net.LocalHostIP, 53)}
	inbound := &session.Inbound{Tag: "resolver"}
	ctx := session.ContextWithInbound(t.Context(), inbound)
	ctx = session.ContextWithOutbounds(ctx, []*session.Outbound{ob})
	ctx, cancel := context.WithCancel(session.ContextWithTimeoutOnly(ctx, true))
	cancel()
	r, w := pipe.New()
	defer w.Close()
	require.NoError(t, w.WriteMultiBuffer(buf.MultiBuffer{queryPacket(t, dnsmessage.TypeMX)}))
	// The resolver's own query should reach the dialer even after parent cancellation.
	err := h.Process(ctx, &transport.Link{Reader: r, Writer: buf.Discard}, testDialer{})
	require.Error(t, err)
	require.Same(t, inbound, probe.inbound)
	require.NoError(t, probe.err)
}

func TestCancelUnblocksResponseWrite(t *testing.T) {
	t.Run("pipe", func(t *testing.T) { testCancelBlockedWrite(t, false) })
	t.Run("wrapped pipe", func(t *testing.T) { testCancelBlockedWrite(t, true) })
}

func testCancelBlockedWrite(t *testing.T, wrapped bool) {
	synctest.Test(t, func(t *testing.T) {
		ob := &session.Outbound{Target: net.UDPDestination(net.LocalHostIP, 53)}
		ctx, snapshot := WithDiagnostics(session.ContextWithOutbounds(t.Context(), []*session.Outbound{ob}))
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		r, w := pipe.New()
		defer w.Close()
		replies, out := pipe.New(pipe.WithSizeLimit(0))
		defer replies.Interrupt()
		require.NoError(t, out.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte{1})}))
		require.NoError(t, w.WriteMultiBuffer(buf.MultiBuffer{queryPacket(t, dnsmessage.TypeMX)}))
		h := &Handler{timeout: time.Minute}
		done := make(chan error, 1)
		link := &transport.Link{Reader: r, Writer: out}
		if wrapped {
			buffered := buf.NewBufferedWriter(&buf.EndpointOverrideWriter{Writer: out})
			require.NoError(t, buffered.SetBuffered(false))
			link.Writer = &dispatcher.SizeStatWriter{Writer: buffered}
		}
		go func() { done <- h.Process(ctx, link, nil) }()
		synctest.Wait()
		require.Equal(t, DiagnosticSnapshot{Queries: 1}, snapshot())
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		synctest.Wait()
		require.Equal(t, DiagnosticSnapshot{Queries: 1, QueryErrors: 1}, snapshot())
		mb, err := replies.ReadMultiBuffer()
		require.NoError(t, err)
		defer buf.ReleaseMulti(mb)
		require.Equal(t, []byte{1}, mb[0].Bytes())
	})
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
		h.handleIPQuery(t.Context(), 1, dnsmessage.TypeA, "a.", writer, nil, nil)
		require.Zero(t, replies.Len())
	}
}

type testDialer struct {
	internet.Dialer
	conn stat.Connection
}

func (d testDialer) Dial(context.Context, net.Destination) (stat.Connection, error) {
	if d.conn == nil {
		return nil, io.ErrClosedPipe
	}
	return d.conn, nil
}

type failedWriter struct{}

func (failedWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	buf.ReleaseMulti(mb)
	return io.ErrClosedPipe
}

func TestQueryDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		name   string
		action RuleAction
		typ    dnsmessage.Type
		fail   bool
		want   DiagnosticSnapshot
	}{
		{"answer", RuleAction_Hijack, dnsmessage.TypeA, false, DiagnosticSnapshot{Answered: 1}},
		{"lookup error", RuleAction_Hijack, dnsmessage.TypeAAAA, true, DiagnosticSnapshot{QueryErrors: 1}},
		{"drop", RuleAction_Drop, dnsmessage.TypeA, false, DiagnosticSnapshot{Dropped: 1}},
		{"reject", RuleAction_Return, dnsmessage.TypeMX, false, DiagnosticSnapshot{Rejected: 1}},
		{"fallback", RuleAction_Hijack, dnsmessage.TypeMX, false, DiagnosticSnapshot{Fallbacks: 1}},
		{"failed fallback", RuleAction_Hijack, dnsmessage.TypeMX, true, DiagnosticSnapshot{FallbackErrors: 1}},
		{"forward", RuleAction_Direct, dnsmessage.TypeMX, false, DiagnosticSnapshot{Forwarded: 1}},
		{"failed forward", RuleAction_Direct, dnsmessage.TypeMX, true, DiagnosticSnapshot{ForwardErrors: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := &Handler{timeout: time.Minute, rules: []*DNSRule{{action: tc.action}}, client: lookupClient{lookup: func() ([]net.IP, uint32, error) {
					if tc.fail {
						return nil, 0, errors.New("lookup failed for private.example")
					}
					return []net.IP{net.IP{127, 0, 0, 1}}, 1, nil
				}}}
				ob := &session.Outbound{Target: net.UDPDestination(net.LocalHostIP, 53)}
				base, other := WithDiagnostics(t.Context())
				ctx, snapshot := WithDiagnostics(session.ContextWithOutbounds(base, []*session.Outbound{ob}))
				ctx, cancel := context.WithCancel(ctx)
				defer cancel()
				r, w := pipe.New()
				defer func() { _ = w.Close() }()
				link := &transport.Link{Reader: r, Writer: buf.Discard}
				var dialer testDialer
				if tc.fail {
					link.Writer = failedWriter{}
				} else if tc.action == RuleAction_Direct {
					local, peer := stdnet.Pipe()
					defer func() { _ = peer.Close() }()
					dialer.conn = local
					go func() { _, _ = peer.Read(make([]byte, 512)) }()
				}
				done := make(chan error, 1)
				go func() { done <- h.Process(ctx, link, dialer) }()
				require.NoError(t, w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte{0}), queryPacket(t, tc.typ)}))
				synctest.Wait()
				cancel()
				<-done
				synctest.Wait()
				tc.want.Queries, tc.want.Malformed = 2, 1
				require.Equal(t, tc.want, snapshot())
				require.Zero(t, other())
			})
		})
	}
}
