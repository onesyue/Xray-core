package freedom

import (
	"context"
	"errors"
	"io"
	stdnet "net"
	"sync/atomic"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/transport/internet/stat"
)

func TestMissingSession(t *testing.T) {
	for _, out := range [][]*session.Outbound{nil, {nil}, {{Target: net.Destination{Network: net.Network_TCP}}}} {
		ctx := session.ContextWithOutbounds(context.Background(), out)
		if new(Handler).Process(ctx, nil, nil) == nil {
			t.Fatal("accepted missing target")
		}
	}
	ctx := freedomSessionCtx(context.Background(), "", net.TCPDestination(net.DomainAddress("test.invalid"), 80))
	for _, cfg := range []*Config{{ProxyProtocol: 1}, {DestinationOverride: &DestinationOverride{}}} {
		if newFreedomHandlerForTest(t, cfg).Process(ctx, newClosedPipeLink(), &scriptedDialer{}) == nil {
			t.Fatal("accepted incomplete connection metadata")
		}
	}
}

type failingNoiseWriter struct{ calls int }

func (w *failingNoiseWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	w.calls++
	buf.ReleaseMulti(mb)
	return io.ErrClosedPipe
}

func TestNoiseFailureReleasesPayload(t *testing.T) {
	sink := new(failingNoiseWriter)
	w := &NoisePacketWriter{Writer: sink, remoteAddr: net.AnyIP, firstWrite: true,
		noises: []*Noise{{ApplyTo: "ip", Packet: []byte{1}}}}
	first, second := buf.New(), buf.New()
	first.Extend(1)
	second.Extend(1)
	err := w.WriteMultiBuffer(buf.MultiBuffer{first, second})
	if !errors.Is(err, io.ErrClosedPipe) || sink.calls != 1 || first.Available() != 0 || second.Available() != 0 {
		t.Fatal("noise failure must release unsent payload and return the write error")
	}
}

type packetStub struct {
	net.PacketConn
	from net.Addr
}

func (p packetStub) ReadFrom([]byte) (int, net.Addr, error) { return 0, p.from, nil }
func (packetStub) WriteTo([]byte, net.Addr) (int, error)    { return 0, nil }

func TestInvalidPacketEndpoints(t *testing.T) {
	for _, addr := range []net.Addr{nil, (*net.UDPAddr)(nil), &net.UDPAddr{}, &net.TCPAddr{}} {
		r := &PacketReader{PacketConnWrapper: &net.PacketConnWrapper{PacketConn: packetStub{from: addr}}, Handler: new(Handler)}
		if mb, err := r.ReadMultiBuffer(); mb != nil || err == nil {
			t.Fatal("invalid packet source accepted")
		}
	}
	w := &PacketWriter{PacketConnWrapper: &net.PacketConnWrapper{PacketConn: packetStub{}}, Handler: new(Handler)}
	b := buf.New()
	b.UDP = &net.Destination{Network: net.Network_UDP}
	if err := w.WriteMultiBuffer(buf.MultiBuffer{b}); err != nil || b.Available() != 0 {
		t.Fatal("invalid destination must be dropped and released")
	}
}

func TestPacketShortWrite(t *testing.T) {
	w := &PacketWriter{PacketConnWrapper: &net.PacketConnWrapper{PacketConn: packetStub{}}}
	b, next := buf.New(), buf.New()
	b.Extend(1)
	if err := w.WriteMultiBuffer(buf.MultiBuffer{b, next}); !errors.Is(err, io.ErrShortWrite) || next.Available() != 0 {
		t.Fatal("short packet write did not stop and release the remaining buffers")
	}
}

// Track child cancellation through context's AfterFunc hook, without waiting
// for a real inactivity deadline.
type trackedParent struct {
	context.Context
	done    chan struct{}
	pending atomic.Int32
}

func (p *trackedParent) Done() <-chan struct{} { return p.done }

func (p *trackedParent) AfterFunc(func()) func() bool {
	p.pending.Add(1)
	return func() bool {
		p.pending.Add(-1)
		return true
	}
}

func TestReleaseSessionTimer(t *testing.T) {
	parent := &trackedParent{Context: context.Background(), done: make(chan struct{})}
	dest := net.TCPDestination(net.DomainAddress("test.invalid"), 80)

	parent.Context = freedomSessionCtx(parent.Context, "", dest)
	d := &scriptedDialer{fn: func(int32, context.Context, net.Destination) (stat.Connection, error) {
		conn, peer := stdnet.Pipe()
		peer.Close()
		return conn, nil
	}}
	err := newFreedomHandlerForTest(t, nil).Process(parent, newClosedPipeLink(), d)

	if err != nil {
		t.Fatal("synthetic session failed")
	}
	if parent.pending.Load() != 0 {
		t.Fatal("completed session retained its cancellation hook")
	}
}
