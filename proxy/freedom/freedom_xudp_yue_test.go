package freedom

import (
	"context"
	stderrors "errors"
	"io"
	stdnet "net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/geodata"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
	_ "github.com/xtls/xray-core/transport/internet/udp"
	"github.com/xtls/xray-core/transport/pipe"
)

type sentUDPPacket struct {
	payload string
	addr    *stdnet.UDPAddr
}

type recordingPacketConn struct {
	mu        sync.Mutex
	packets   []sentUDPPacket
	doneAfter int
	readDone  chan struct{}
	closeRead sync.Once
}

func newRecordingPacketConn(doneAfter int) *recordingPacketConn {
	return &recordingPacketConn{
		doneAfter: doneAfter,
		readDone:  make(chan struct{}),
	}
}

func (c *recordingPacketConn) finishRead() {
	c.closeRead.Do(func() { close(c.readDone) })
}

func (c *recordingPacketConn) ReadFrom([]byte) (int, stdnet.Addr, error) {
	<-c.readDone
	return 0, nil, io.EOF
}

func (c *recordingPacketConn) WriteTo(p []byte, addr stdnet.Addr) (int, error) {
	u, _ := addr.(*stdnet.UDPAddr)
	var cloned *stdnet.UDPAddr
	if u != nil {
		cloned = &stdnet.UDPAddr{
			IP:   append(stdnet.IP(nil), u.IP...),
			Port: u.Port,
			Zone: u.Zone,
		}
	}
	c.mu.Lock()
	c.packets = append(c.packets, sentUDPPacket{payload: string(p), addr: cloned})
	count := len(c.packets)
	c.mu.Unlock()
	if c.doneAfter > 0 && count >= c.doneAfter {
		c.finishRead()
	}
	return len(p), nil
}

func (c *recordingPacketConn) Close() error {
	c.finishRead()
	return nil
}

func (c *recordingPacketConn) LocalAddr() stdnet.Addr           { return &stdnet.UDPAddr{IP: stdnet.IPv4zero} }
func (c *recordingPacketConn) SetDeadline(time.Time) error      { return nil }
func (c *recordingPacketConn) SetReadDeadline(time.Time) error  { return nil }
func (c *recordingPacketConn) SetWriteDeadline(time.Time) error { return nil }
func (c *recordingPacketConn) snapshot() []sentUDPPacket {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]sentUDPPacket(nil), c.packets...)
}

type policyUDPDialer struct {
	mu       sync.Mutex
	resolved []net.Destination
	sawInb   atomic.Bool
	sawFree  atomic.Bool
	table    map[string]stdnet.IP
	blocked  map[string]bool
}

func (d *policyUDPDialer) Dial(_ context.Context, _ net.Address, dest net.Destination, _ *internet.SocketConfig) (net.Conn, error) {
	return nil, stderrors.New("unexpected Dial in PacketWriter test: " + dest.String())
}

func (d *policyUDPDialer) DestIpAddress() net.IP { return nil }

func (d *policyUDPDialer) ResolveUDPDestination(ctx context.Context, dest net.Destination) (*stdnet.UDPAddr, error) {
	d.mu.Lock()
	d.resolved = append(d.resolved, dest)
	d.mu.Unlock()

	if session.InboundFromContext(ctx) != nil {
		d.sawInb.Store(true)
	}
	if obs := session.OutboundsFromContext(ctx); len(obs) > 0 && obs[len(obs)-1].Name == "freedom" {
		d.sawFree.Store(true)
	}

	if dest.Address == nil {
		return nil, stderrors.New("missing UDP destination address")
	}
	if dest.Address.Family().IsDomain() {
		host := dest.Address.Domain()
		if d.blocked[host] {
			return nil, stderrors.New("egresspolicy: blocked metadata host " + host)
		}
		ip, ok := d.table[host]
		if !ok {
			return nil, &stdnet.DNSError{Err: "no such host", Name: host, IsNotFound: true}
		}
		if d.blocked[ip.String()] {
			return nil, stderrors.New("egresspolicy: blocked resolved IP " + ip.String())
		}
		return &stdnet.UDPAddr{IP: ip, Port: int(dest.Port)}, nil
	}
	ip := dest.Address.IP()
	if d.blocked[ip.String()] {
		return nil, stderrors.New("egresspolicy: blocked IP literal " + ip.String())
	}
	return &stdnet.UDPAddr{IP: ip, Port: int(dest.Port)}, nil
}

func (d *policyUDPDialer) calls() []net.Destination {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]net.Destination(nil), d.resolved...)
}

func newXUDPPacket(payload string, dest net.Destination) *buf.Buffer {
	b := buf.New()
	_, _ = b.WriteString(payload)
	d := dest
	b.UDP = &d
	return b
}

func TestFreedomXUDPSwitchedDestinationInvokesResolverCacheAndPolicy(t *testing.T) {
	resolver := &policyUDPDialer{
		table: map[string]stdnet.IP{
			"turn.example.com":     stdnet.IPv4(93, 184, 216, 34),
			"evil-dns.example.com": stdnet.IPv4(169, 254, 169, 254),
		},
		blocked: map[string]bool{
			"metadata.google.internal": true,
			"169.254.169.254":          true,
			"100.100.100.200":          true,
		},
	}
	internet.UseAlternativeSystemDialer(resolver)
	t.Cleanup(func() { internet.UseAlternativeSystemDialer(nil) })

	rec := newRecordingPacketConn(6)
	initDest := net.UDPDestination(net.IPAddress(stdnet.IPv4(1, 1, 1, 1)), 53)
	wrapper := &net.PacketConnWrapper{
		PacketConn: rec,
		Dest:       &stdnet.UDPAddr{IP: stdnet.IPv4(1, 1, 1, 1), Port: 53},
	}

	h := newFreedomHandlerForTest(t, &Config{})
	// Simulate XUDP inside mux/server.go where ContextWithTimeoutOnly(ctx, true) is set.
	ctx := freedomSessionCtx(session.ContextWithTimeoutOnly(context.Background(), true), "vless", initDest)

	dialer := &scriptedDialer{
		fn: func(_ int32, _ context.Context, _ net.Destination) (stat.Connection, error) {
			return wrapper, nil
		},
	}

	ur, uw := pipe.New()
	dr, dw := pipe.New()
	defer dr.Interrupt()

	switchedTurn := net.UDPDestination(net.DomainAddress("turn.example.com"), 3478)
	blockedMetaHost := net.UDPDestination(net.DomainAddress("metadata.google.internal"), 53)
	blockedRebindHost := net.UDPDestination(net.DomainAddress("evil-dns.example.com"), 53)
	blockedMetaIP := net.UDPDestination(net.IPAddress(stdnet.IPv4(100, 100, 100, 200)), 80)
	blockedNAT64 := net.UDPDestination(net.ParseAddress("64:ff9b::a00:1"), 53)
	publicIP := net.UDPDestination(net.IPAddress(stdnet.IPv4(8, 8, 8, 8)), 53)

	// Send batch:
	// 1. initial target (1.1.1.1:53) -> cached from initial dial, 0 resolver calls
	// 2. switched domain turn.example.com:3478 (x3 back-to-back) -> 1 resolver call total (1-slot cache!)
	// 3. blocked metadata.google.internal -> dropped by resolver policy
	// 4. blocked evil-dns.example.com -> 169.254.169.254 -> dropped by resolver policy
	// 5. blocked IP literal 100.100.100.200 -> dropped by resolver policy & defaultBlockPrivateRule
	// 6. blocked NAT64 64:ff9b::a00:1 -> dropped by defaultBlockPrivateRule
	// 7. public IP 8.8.8.8:53 (x2 back-to-back) -> 1 resolver call total
	packets := buf.MultiBuffer{
		newXUDPPacket("init-1", initDest),
		newXUDPPacket("turn-1", switchedTurn),
		newXUDPPacket("turn-2", switchedTurn),
		newXUDPPacket("turn-3", switchedTurn),
		newXUDPPacket("drop-meta-host", blockedMetaHost),
		newXUDPPacket("drop-rebind", blockedRebindHost),
		newXUDPPacket("drop-meta-ip", blockedMetaIP),
		newXUDPPacket("drop-nat64", blockedNAT64),
		newXUDPPacket("dns8-1", publicIP),
		newXUDPPacket("dns8-2", publicIP),
	}
	if err := uw.WriteMultiBuffer(packets); err != nil {
		t.Fatal(err)
	}
	_ = uw.Close()

	if err := h.Process(ctx, &transport.Link{Reader: ur, Writer: dw}, dialer); err != nil {
		t.Fatalf("Process returned unexpected error: %v", err)
	}

	if !resolver.sawInb.Load() || !resolver.sawFree.Load() {
		t.Fatalf("TimeoutOnly XUDP context stripped session metadata: sawInbound=%t sawFreedom=%t",
			resolver.sawInb.Load(), resolver.sawFree.Load())
	}

	sent := rec.snapshot()
	wantPayloads := []struct {
		payload string
		ip      string
		port    int
	}{
		{"init-1", "1.1.1.1", 53},
		{"turn-1", "93.184.216.34", 3478},
		{"turn-2", "93.184.216.34", 3478},
		{"turn-3", "93.184.216.34", 3478},
		{"dns8-1", "8.8.8.8", 53},
		{"dns8-2", "8.8.8.8", 53},
	}
	if len(sent) != len(wantPayloads) {
		t.Fatalf("sent %d UDP packets (%+v), want %d", len(sent), sent, len(wantPayloads))
	}
	for i, want := range wantPayloads {
		if sent[i].payload != want.payload || sent[i].addr.IP.String() != want.ip || sent[i].addr.Port != want.port {
			t.Fatalf("packet[%d] = (%q, %v), want (%q, %s:%d)",
				i, sent[i].payload, sent[i].addr, want.payload, want.ip, want.port)
		}
	}

	// Verify 1-slot caching: turn.example.com:3478 (3 back-to-back packets) and
	// 8.8.8.8:53 (2 back-to-back packets) must each trigger only 1 ResolveUDPDestination call!
	calls := resolver.calls()
	var turnCalls, dns8Calls int
	for _, c := range calls {
		switch c {
		case switchedTurn:
			turnCalls++
		case publicIP:
			dns8Calls++
		}
	}
	if turnCalls != 1 || dns8Calls != 1 {
		t.Fatalf("1-slot cache failed: turnCalls=%d dns8Calls=%d (all calls=%v)", turnCalls, dns8Calls, calls)
	}
}

func TestPrivateIPMatcherBlocksAllTransitionAndPrivatePrefixes(t *testing.T) {
	m := geodata.GetPrivateIPMatcher()

	blocked := []string{
		"127.0.0.1",
		"10.0.0.1",
		"100.64.0.1",
		"169.254.169.254",
		"172.16.0.1",
		"192.168.1.1",
		"::1",
		"::",
		"64:ff9b::a00:1",           // 64:ff9b::/96 (NAT64 well-known)
		"64:ff9b:1::a00:1",         // 64:ff9b:1::/48 (NAT64 local-use)
		"2002:7f00:1::1",           // 2002::/16 (6to4)
		"2001:0:4136:e378::1",      // 2001::/32 (Teredo)
		"::ffff:0:169.254.169.254", // ::ffff:0:0:0/96 (SIIT IPv4-translated)
		"::ffff:0:8.8.8.8",         // ::ffff:0:0:0/96 (SIIT IPv4-translated)
		"0:0:0:0:0:0:a9fe:a9fe",    // ::/96 (deprecated IPv4-compatible)
		"0:0:0:0:0:0:808:808",      // ::/96 (deprecated IPv4-compatible)
		"::ffff:127.0.0.1",         // IPv4-mapped loopback
		"::ffff:169.254.169.254",   // IPv4-mapped metadata
		"fc00::1",
		"fe80::1",
		"febf:ffff:ffff:ffff:ffff:ffff:ffff:ffff", // upper bound of fe80::/10
		"fec0::1", // RFC 3879 deprecated IPv6 site-local fec0::/10
		"feff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", // upper bound of fec0::/10
	}
	for _, raw := range blocked {
		ip := stdnet.ParseIP(raw)
		if ip == nil {
			t.Fatalf("failed to parse test IP %q", raw)
		}
		if !m.Match(ip) {
			t.Errorf("GetPrivateIPMatcher().Match(%q) = false, want true", raw)
		}
		if addr := net.IPAddress(ip); addr == nil || !defaultBlockPrivateRule.Apply(net.Network_UDP, addr, 53) {
			t.Errorf("defaultBlockPrivateRule did not block %q", raw)
		}
	}

	allowed := []string{
		"1.1.1.1",
		"8.8.8.8",
		"93.184.216.34",
		"::ffff:8.8.8.8",
		"2606:4700:4700::1111",
		"2001:4860:4860::8888",
		"fe00::1", // outside fc00::/7, fe80::/10, and fec0::/10
		"fe7f:ffff:ffff:ffff:ffff:ffff:ffff:ffff", // immediately below fe80::/10
	}
	for _, raw := range allowed {
		ip := stdnet.ParseIP(raw)
		if ip == nil {
			t.Fatalf("failed to parse public test IP %q", raw)
		}
		if m.Match(ip) {
			t.Errorf("GetPrivateIPMatcher().Match(%q) = true, want false", raw)
		}
	}
}

type failingMultiBufferWriter struct{}

func (failingMultiBufferWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	buf.ReleaseMulti(mb)
	return stderrors.New("simulated noise write failure")
}

func TestNoisePacketWriterReleasesCallerMultiBufferOnError(t *testing.T) {
	w := &NoisePacketWriter{
		Writer:     failingMultiBufferWriter{},
		noises:     []*Noise{{ApplyTo: "ip", Packet: []byte{0x01, 0x02}}},
		firstWrite: true,
		remoteAddr: net.ParseAddress("1.1.1.1"),
	}
	payload := buf.New()
	_, _ = payload.Write([]byte("caller-udp-payload"))
	err := w.WriteMultiBuffer(buf.MultiBuffer{payload})
	if err == nil {
		t.Fatal("expected error from failing underlying writer")
	}
	if !payload.IsEmpty() {
		t.Fatal("NoisePacketWriter leaked caller MultiBuffer on noise write error")
	}
}
