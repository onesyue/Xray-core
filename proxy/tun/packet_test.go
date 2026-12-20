package tun

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"math"
	"testing"
)

func parsePacket(b []byte, rest int) (packet, bool) {
	p, status := decodePacket(b, rest)
	return p, status == packetOK
}

func (r *reassembly) add(p packet) (packet, bool) {
	p, status := r.assemble(p)
	return p, status == packetOK
}

func TestPacketBounds(t *testing.T) {
	b := make([]byte, ipv4HeaderSize)
	b[0] = 0x45
	binary.BigEndian.PutUint16(b[2:], 20)
	for _, rest := range []int{-1, math.MaxInt} {
		if _, ok := parsePacket(b, rest); ok {
			t.Fatalf("tail length %d accepted", rest)
		}
	}
	b[0] = 0x46
	binary.BigEndian.PutUint16(b[2:], 24)
	if _, ok := parsePacket(b, 4); ok {
		t.Fatal("IPv4 options outside the first buffer accepted")
	}
	b[0] = 0x45
	if p, ok := parsePacket(b, 4); !ok || p.rest != 4 || len(p.payload) != 0 {
		t.Fatal("valid split payload rejected")
	}
	options := bytes.Clone(b)
	options[0] = 0x46
	for _, h := range [][]byte{nil, {0x45}, {0x60}, options, append(b, make([]byte, 9)...)} {
		if err := writeFragments(nil, 28, 0, h, []byte{1}); err == nil {
			t.Fatal("invalid fragment header accepted")
		}
	}
}

func TestPacketDiagnostics(t *testing.T) {
	p, l := newPeer(t, "10.0.0.1:1234", "10.0.0.2:80")
	ctx, snapshot := WithDiagnostics(context.Background())
	s, err := NewStack(ctx, StackOptions{Tun: l, MTU: testMTU}, handler(echo))
	if err != nil {
		t.Fatal(err)
	}
	defer checkClose(t, s)
	syn := p.bytes(p.seq, tcpSyn, nil, nil)
	change := func(at int, value byte) []byte {
		b := bytes.Clone(syn)
		b[at] = value
		return b
	}
	v6 := make([]byte, ipv6HeaderSize+8)
	v6[0], v6[5], v6[41] = 0x60, 8, 1
	frag := bytes.Clone(v6[:ipv6HeaderSize])
	frag[5], frag[6] = 0, protoFragment
	shortTCP := bytes.Clone(syn[:len(syn)-1])
	setIPLength(shortTCP[:ipv4HeaderSize], len(shortTCP))
	badUDP := udpPacket(p.src, p.dst, nil)
	badUDP[ipv4HeaderSize+5] = 7
	for _, tc := range []struct {
		name   string
		b      []byte
		reason packetStatus
	}{
		{"empty", nil, packetTruncated},
		{"short v4", syn[:19], packetTruncated},
		{"short v6", v6[:39], packetTruncated},
		{"v6 extension", v6, packetTruncated},
		{"v6 fragment", frag, packetTruncated},
		{"short IP payload", syn[:len(syn)-1], packetTruncated},
		{"short TCP", shortTCP, packetTruncated},
		{"TCP data offset past end", change(ipv4HeaderSize+12, 0xf0), packetTruncated},
		{"IP version", change(0, 0x75), packetInvalid},
		{"IP header length", change(0, 0x44), packetInvalid},
		{"IP total length", change(3, 19), packetInvalid},
		{"reserved IPv4 flag", change(6, 0x80), packetInvalid},
		{"conflicting fragment flags", change(6, 0x60), packetInvalid},
		{"TCP data offset", change(ipv4HeaderSize+12, 0x40), packetInvalid},
		{"TCP flags", change(ipv4HeaderSize+13, tcpSyn|tcpFin), packetInvalid},
		{"short option", p.bytes(p.seq, tcpSyn, []byte{1, 1, 1, 2}, nil), packetInvalid},
		{"option overrun", p.bytes(p.seq, tcpSyn, []byte{2, 5, 1, 1}, nil), packetInvalid},
		{"zero option length", p.bytes(p.seq, tcpSyn, []byte{2, 0, 1, 1}, nil), packetInvalid},
		{"UDP length", badUDP, packetInvalid},
		{"unsupported protocol", change(9, 253), packetDropped},
		{"loopback", change(12, 127), packetDropped},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := snapshot()
			want.DroppedPackets++
			switch tc.reason {
			case packetTruncated:
				want.TruncatedPackets++
			case packetInvalid:
				want.InvalidPackets++
			}
			s.Input(tc.b)
			if got := snapshot(); got != want || len(p.sent) != 0 {
				t.Fatalf("got %+v and %d replies, want %+v and no replies", got, len(p.sent), want)
			}
		})
	}
	before := snapshot()
	parts := split(syn, 16, 42)
	s.Input(parts[0])
	s.Input(parts[1])
	if got := snapshot(); got != before {
		t.Fatalf("valid fragments or pending handshake changed diagnostics from %+v to %+v", before, got)
	}
	if seg := p.receive(); seg.flags != tcpSyn|tcpAck {
		t.Fatal("no SYN-ACK after reassembly")
	}
}

type sizedLink struct {
	*link
	sizes []int
}

func (l *sizedLink) ReadParts(_ [][]byte) (int, error) {
	if len(l.sizes) == 0 {
		return 0, io.EOF
	}
	n := l.sizes[0]
	l.sizes = l.sizes[1:]
	return n, nil
}

func TestSegmentReadBounds(t *testing.T) {
	l := &sizedLink{link: newLink(), sizes: []int{-1, 1<<16 + 1, 0}}
	l.segments = true
	ctx, snapshot := WithDiagnostics(context.Background())
	s, err := NewStack(ctx, StackOptions{Tun: l, MTU: testMTU}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer checkClose(t, s)
	if err := s.(*stack).readSegments(); err != io.EOF {
		t.Fatal(err)
	}
	if got := snapshot(); got != (DiagnosticSnapshot{DroppedPackets: 3, InvalidPackets: 2, TruncatedPackets: 1}) {
		t.Fatalf("invalid read sizes counted as %+v", got)
	}
}

func TestStackDiagnosticDrops(t *testing.T) {
	ctx, snapshot := WithDiagnostics(context.Background())
	p, l := newPeer(t, "10.0.0.1:1234", "10.0.0.2:80")
	s, err := NewStack(ctx, StackOptions{Tun: l, MTU: testMTU, Remote: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer checkClose(t, s)
	s.Input(summed(ping(p.src.Addr(), p.dst.Addr())))
	s.Input(udpPacket(p.src, p.dst, nil))
	bad := p.bytes(p.seq, tcpSyn, nil, nil)
	bad[len(bad)-1] ^= 1
	s.Input(bad)
	if got := snapshot(); got != (DiagnosticSnapshot{DroppedPackets: 3, InvalidPackets: 1}) {
		t.Fatalf("unowned ICMP, unbound UDP and bad TCP checksum counted as %+v", got)
	}
}
