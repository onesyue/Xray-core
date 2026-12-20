package freedom

import (
	"context"
	stderrors "errors"
	stdnet "net"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/dns"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
	_ "github.com/xtls/xray-core/transport/internet/tcp"
	"github.com/xtls/xray-core/transport/pipe"
)

type stubPolicyManager struct{}

func (stubPolicyManager) Type() interface{} { return policy.ManagerType() }
func (stubPolicyManager) Start() error      { return nil }
func (stubPolicyManager) Close() error      { return nil }
func (stubPolicyManager) ForLevel(uint32) policy.Session {
	p := policy.SessionDefault()
	p.Timeouts.ConnectionIdle = 2 * time.Second
	p.Timeouts.DownlinkOnly = 1 * time.Second
	p.Timeouts.UplinkOnly = 1 * time.Second
	return p
}
func (stubPolicyManager) ForSystem() policy.System { return policy.System{} }

type scriptedDialer struct {
	calls atomic.Int32
	fn    func(attempt int32, ctx context.Context, dest net.Destination) (stat.Connection, error)
}

func (d *scriptedDialer) Dial(ctx context.Context, dest net.Destination) (stat.Connection, error) {
	n := d.calls.Add(1)
	return d.fn(n, ctx, dest)
}

func (d *scriptedDialer) DestIpAddress() net.IP { return nil }

func (d *scriptedDialer) SetOutboundGateway(context.Context, *session.Outbound) {}

func newClosedPipeLink() *transport.Link {
	ur, uw := pipe.New()
	dr, dw := pipe.New()
	_ = uw.Close()
	_ = dr
	return &transport.Link{Reader: ur, Writer: dw}
}

func newFreedomHandlerForTest(t *testing.T, cfg *Config) *Handler {
	t.Helper()
	if cfg == nil {
		cfg = &Config{}
	}
	h := &Handler{}
	if err := h.Init(cfg, stubPolicyManager{}); err != nil {
		t.Fatalf("Handler.Init: %v", err)
	}
	return h
}

func freedomSessionCtx(parent context.Context, inboundName string, dest net.Destination) context.Context {
	ctx := session.ContextWithOutbounds(parent, []*session.Outbound{{Target: dest}})
	if inboundName != "" {
		ctx = session.ContextWithInbound(ctx, &session.Inbound{Name: inboundName})
	}
	return ctx
}

func TestFreedomFastFailsOnDeterministicDialErrors(t *testing.T) {
	deterministicCases := []struct {
		name string
		err  error
	}{
		{
			name: "ECONNREFUSED",
			err: &stdnet.OpError{
				Op:  "dial",
				Net: "tcp",
				Err: os.NewSyscallError("connect", syscall.ECONNREFUSED),
			},
		},
		{
			name: "ENETUNREACH",
			err: &stdnet.OpError{
				Op:  "dial",
				Net: "tcp",
				Err: os.NewSyscallError("connect", syscall.ENETUNREACH),
			},
		},
		{
			name: "NXDOMAIN",
			err: &stdnet.DNSError{
				Err:        "no such host",
				Name:       "nxdomain.invalid",
				IsNotFound: true,
			},
		},
		{
			name: "DNSEmptyResponse",
			err:  dns.ErrEmptyResponse,
		},
		{
			name: "BlockedPrivateEgress",
			err:  stderrors.New("xray: blocked private or metadata egress destination"),
		},
		{
			name: "NoUsableEgressIP",
			err:  stderrors.New("xray: domain resolved to no usable egress IP address"),
		},
	}

	for _, tc := range deterministicCases {
		t.Run(tc.name, func(t *testing.T) {
			h := newFreedomHandlerForTest(t, &Config{
				FinalRules: []*FinalRuleConfig{{Action: RuleAction_Allow}},
			})
			dialer := &scriptedDialer{
				fn: func(_ int32, _ context.Context, _ net.Destination) (stat.Connection, error) {
					return nil, tc.err
				},
			}
			dest := net.TCPDestination(net.DomainAddress("dead.example.com"), 443)
			ctx := freedomSessionCtx(context.Background(), "vless", dest)

			start := time.Now()
			err := h.Process(ctx, newClosedPipeLink(), dialer)
			elapsed := time.Since(start)

			if err == nil {
				t.Fatal("expected dial failure error")
			}
			if got := dialer.calls.Load(); got != 1 {
				t.Fatalf("dialer calls = %d, want 1 (must not retry deterministic error %v)", got, tc.err)
			}
			if elapsed >= 50*time.Millisecond {
				t.Fatalf("fast-fail took %v, want <50ms", elapsed)
			}
		})
	}
}

func TestFreedomRealLoopbackECONNREFUSEDFailsFast(t *testing.T) {
	// Allocate and immediately close an ephemeral TCP listener to get a
	// guaranteed closed loopback port producing kernel ECONNREFUSED.
	ln, err := stdnet.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closedPort := net.Port(ln.Addr().(*stdnet.TCPAddr).Port)
	_ = ln.Close()

	h := newFreedomHandlerForTest(t, &Config{
		FinalRules: []*FinalRuleConfig{{Action: RuleAction_Allow}},
	})
	var calls atomic.Int32
	dialer := &scriptedDialer{
		fn: func(_ int32, ctx context.Context, dest net.Destination) (stat.Connection, error) {
			calls.Add(1)
			return internet.Dial(ctx, dest, nil)
		},
	}
	dest := net.TCPDestination(net.LocalHostIP, closedPort)
	ctx := freedomSessionCtx(context.Background(), "vless", dest)

	start := time.Now()
	err = h.Process(ctx, newClosedPipeLink(), dialer)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected ECONNREFUSED failure")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("real loopback ECONNREFUSED dial attempts = %d, want 1", got)
	}
	if elapsed >= 50*time.Millisecond {
		t.Fatalf("real loopback ECONNREFUSED took %v, want <50ms (was >=1000ms)", elapsed)
	}
}

func TestFreedomCanceledContextAbortsRetryBackoffImmediately(t *testing.T) {
	h := newFreedomHandlerForTest(t, &Config{
		FinalRules: []*FinalRuleConfig{{Action: RuleAction_Allow}},
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dialer := &scriptedDialer{
		fn: func(attempt int32, _ context.Context, _ net.Destination) (stat.Connection, error) {
			if attempt == 2 {
				// Attempt 1 -> 0ms backoff -> Attempt 2 -> 100ms backoff.
				// Cancel right as attempt 2 fails so OnContext sees ctx.Err() != nil.
				go func() {
					time.Sleep(10 * time.Millisecond)
					cancel()
				}()
			}
			return nil, &stdnet.DNSError{
				Err:         "temporary resolver timeout",
				Name:        "flaky.example.com",
				IsTimeout:   true,
				IsTemporary: true,
			}
		},
	}

	dest := net.TCPDestination(net.DomainAddress("flaky.example.com"), 443)
	sctx := freedomSessionCtx(ctx, "vless", dest)

	start := time.Now()
	err := h.Process(sctx, newClosedPipeLink(), dialer)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected canceled error")
	}
	if !stderrors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want cause context.Canceled", err)
	}
	if elapsed >= 50*time.Millisecond {
		t.Fatalf("context cancel during retry backoff took %v, want <50ms", elapsed)
	}
}

type partialDialConn struct {
	net.Conn
	closes int
}

func (c *partialDialConn) Close() error {
	c.closes++
	return nil
}

func TestFreedomUnclaimedDial(t *testing.T) {
	for _, tc := range []struct {
		name          string
		dialErr, want error
	}{
		{"partial failure", syscall.ECONNREFUSED, syscall.ECONNREFUSED},
		{"late success", nil, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newFreedomHandlerForTest(t, &Config{FinalRules: []*FinalRuleConfig{{Action: RuleAction_Allow}}})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			conn := new(partialDialConn)
			dialer := &scriptedDialer{fn: func(int32, context.Context, net.Destination) (stat.Connection, error) {
				if tc.dialErr == nil {
					cancel()
				}
				return conn, tc.dialErr
			}}
			ctx = freedomSessionCtx(ctx, "", net.TCPDestination(net.LocalHostIP, 80))
			err := h.Process(ctx, newClosedPipeLink(), dialer)
			if !stderrors.Is(err, tc.want) || conn.closes != 1 || dialer.calls.Load() != 1 {
				t.Fatalf("got %v, %d closes, %d dials", err, conn.closes, dialer.calls.Load())
			}
		})
	}
}

func TestFreedomPreservesRetriesOnTransientDialFailures(t *testing.T) {
	h := newFreedomHandlerForTest(t, &Config{
		FinalRules: []*FinalRuleConfig{{Action: RuleAction_Allow}},
	})
	clientSide, serverSide := stdnet.Pipe()
	defer serverSide.Close()
	go func() {
		_, _ = serverSide.Read(make([]byte, 16))
		_ = serverSide.Close()
	}()

	dialer := &scriptedDialer{
		fn: func(attempt int32, _ context.Context, _ net.Destination) (stat.Connection, error) {
			if attempt < 3 {
				return nil, &stdnet.DNSError{
					Err:         "temporary upstream timeout",
					Name:        "transient.example.com",
					IsTimeout:   true,
					IsTemporary: true,
				}
			}
			return stat.Connection(clientSide), nil
		},
	}

	dest := net.TCPDestination(net.DomainAddress("transient.example.com"), 443)
	ctx := freedomSessionCtx(context.Background(), "vless", dest)

	ur, uw := pipe.New()
	dr, dw := pipe.New()
	_ = uw.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("ping"))})
	_ = uw.Close()
	go func() {
		for {
			mb, err := dr.ReadMultiBuffer()
			if !mb.IsEmpty() {
				buf.ReleaseMulti(mb)
			}
			if err != nil {
				return
			}
		}
	}()

	if err := h.Process(ctx, &transport.Link{Reader: ur, Writer: dw}, dialer); err != nil {
		t.Fatalf("transient error recovery failed: %v", err)
	}
	if got := dialer.calls.Load(); got != 3 {
		t.Fatalf("dialer calls = %d, want 3", got)
	}
}

type fakeTCPAddrConn struct {
	stdnet.Conn
	remote *stdnet.TCPAddr
}

func (c *fakeTCPAddrConn) RemoteAddr() stdnet.Addr { return c.remote }

type zeroOSDNSDialer struct {
	calls atomic.Int32
	conn  stdnet.Conn
}

func (d *zeroOSDNSDialer) Dial(_ context.Context, _ net.Address, dest net.Destination, _ *internet.SocketConfig) (net.Conn, error) {
	d.calls.Add(1)
	if !dest.Address.Family().IsDomain() {
		return nil, stderrors.New("expected unresolved domain destination under AS_IS")
	}
	return d.conn, nil
}

func (d *zeroOSDNSDialer) DestIpAddress() net.IP { return nil }

func TestFreedomAsIsSkipsUpfrontDefaultResolverAndPreservesPreSYNPrivateBlock(t *testing.T) {
	// 1. Verify an installed AlternativeSystemDialer receives the domain
	// directly under AS_IS with defaultBlockPrivateRule active ("vless" inbound),
	// without freedom calling net.DefaultResolver.LookupIPAddr first.
	c1, s1 := stdnet.Pipe()
	defer s1.Close()
	go func() {
		_ = s1.Close()
	}()
	alt := &zeroOSDNSDialer{
		conn: &fakeTCPAddrConn{
			Conn:   c1,
			remote: &stdnet.TCPAddr{IP: stdnet.IPv4(93, 184, 216, 34), Port: 443},
		},
	}
	internet.UseAlternativeSystemDialer(alt)
	t.Cleanup(func() { internet.UseAlternativeSystemDialer(nil) })

	h := newFreedomHandlerForTest(t, &Config{})
	sysDialer := &scriptedDialer{
		fn: func(_ int32, ctx context.Context, dest net.Destination) (stat.Connection, error) {
			return internet.Dial(ctx, dest, nil)
		},
	}
	dest := net.TCPDestination(net.DomainAddress("cached-only.yue.invalid"), 443)
	ctx := freedomSessionCtx(context.Background(), "vless", dest)
	_ = h.Process(ctx, newClosedPipeLink(), sysDialer)
	if got := alt.calls.Load(); got != 1 {
		t.Fatalf("AlternativeSystemDialer calls = %d, want 1", got)
	}

	// 2. Restore DefaultSystemDialer and verify a domain resolving to 127.0.0.1
	// ("localhost") is blocked inside DefaultSystemDialer's Control hook BEFORE
	// any TCP SYN reaches the local listener (accepted == 0).
	internet.UseAlternativeSystemDialer(nil)

	ln, err := stdnet.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var accepted atomic.Int32
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			_ = c.Close()
		}
	}()
	port := net.Port(ln.Addr().(*stdnet.TCPAddr).Port)

	hBlock := newFreedomHandlerForTest(t, &Config{
		FinalRules: []*FinalRuleConfig{{
			Action:     RuleAction_Block,
			BlockDelay: &Range{Min: 0, Max: 0},
			Ip: []*geodata.IPRule{{
				Value: &geodata.IPRule_Custom{
					Custom: &geodata.CIDRRule{
						Cidr: &geodata.CIDR{Ip: []byte{127, 0, 0, 0}, Prefix: 8},
					},
				},
			}},
		}},
	})
	blockDest := net.TCPDestination(net.DomainAddress("localhost"), port)
	blockCtx := freedomSessionCtx(context.Background(), "vless", blockDest)
	if err := hBlock.Process(blockCtx, newClosedPipeLink(), sysDialer); err != nil {
		t.Fatalf("blocked localhost process returned unexpected error: %v", err)
	}
	if got := accepted.Load(); got != 0 {
		t.Fatalf("private loopback listener accepted %d connection(s), want 0 (pre-SYN Control block failed)", got)
	}
}

func TestFreedomRejectsMissingSessionBeforeDial(t *testing.T) {
	dest := net.TCPDestination(net.LocalHostIP, 443)
	withoutInbound := freedomSessionCtx(t.Context(), "", dest)
	for _, tc := range []struct {
		name    string
		ctx     context.Context
		version uint32
	}{
		{"no outbound", t.Context(), 0},
		{"nil outbound", session.ContextWithOutbounds(t.Context(), []*session.Outbound{nil}), 0},
		{"missing address", freedomSessionCtx(t.Context(), "", net.TCPDestination(nil, 443)), 0},
		{"PROXY v1 missing inbound", withoutInbound, 1},
		{"PROXY v2 missing inbound", withoutInbound, 2},
		{"PROXY missing source address", session.ContextWithInbound(withoutInbound, &session.Inbound{
			Source: net.TCPDestination(nil, 1234),
		}), 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newFreedomHandlerForTest(t, &Config{ProxyProtocol: tc.version})
			dialer := &scriptedDialer{fn: func(int32, context.Context, net.Destination) (stat.Connection, error) {
				return nil, syscall.ECONNREFUSED
			}}
			if err := h.Process(tc.ctx, newClosedPipeLink(), dialer); err == nil || dialer.calls.Load() != 0 {
				t.Fatalf("Process error = %v, dial attempts = %d, want rejection before dial", err, dialer.calls.Load())
			}
		})
	}
}
