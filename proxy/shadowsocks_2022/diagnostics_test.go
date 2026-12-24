package shadowsocks_2022

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/common/signal"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet/stat"
)

func methodForTest(t *testing.T, name string) (*CipherMethod, []byte) {
	t.Helper()
	m, err := GetCipherMethod(name)
	if err != nil {
		t.Fatal("method unavailable")
	}
	return m, make([]byte, m.KeySaltLength)
}

func codecsForTest(t *testing.T, name string) (*UDPCodec, *ClientUDPSession) {
	t.Helper()
	method, key := methodForTest(t, name)
	server, err := NewUDPServerCodec(method, key, time.Minute)
	if err != nil {
		t.Fatal("server codec setup failed")
	}
	codec, err := NewUDPPacketCodec(method, [][]byte{key})
	if err != nil {
		t.Fatal("client codec setup failed")
	}
	client, err := codec.NewClientSession()
	if err != nil {
		t.Fatal("session setup failed")
	}
	return server, client
}

type packetConn struct {
	stat.Connection
	packets [][]byte
}

func (c *packetConn) Read(p []byte) (int, error) {
	if len(c.packets) == 0 {
		return 0, io.EOF
	}
	data := c.packets[0]
	c.packets = c.packets[1:]
	return copy(p, data), nil
}
func (*packetConn) SetReadDeadline(time.Time) error { return nil }
func (*packetConn) Close() error                    { return nil }

func TestInboundDiagnostics(t *testing.T) {
	ctx, snapshot := WithDiagnostics(session.ContextWithInbound(context.Background(), &session.Inbound{}))
	if diagnosticsFromContext(context.Background()) != nil {
		t.Fatal("enabled by default")
	}
	server, client := codecsForTest(t, MethodAES128GCM)
	dest := net.UDPDestination(net.DomainAddress("test.invalid"), 7)
	packet, err := client.EncodePacket(dest, nil)
	if err != nil {
		t.Fatal("packet setup failed")
	}
	defer packet.Release()
	if _, err := server.DecodePacket(packet.Bytes()); err != nil {
		t.Fatal("first packet rejected")
	}
	bad, err := client.EncodePacket(dest, []byte{1})
	if err != nil {
		t.Fatal("packet setup failed")
	}
	defer bad.Release()
	bad.Bytes()[bad.Len()-1] ^= 1
	inbound := Inbound{udpCodec: server, method: server.method, policyManager: policy.DefaultManager{}}
	conn := &packetConn{packets: [][]byte{{1}, packet.Bytes(), bad.Bytes()}}
	if err := inbound.Process(ctx, net.Network_UDP, conn, nil); err != io.EOF {
		t.Fatal("unexpected UDP end")
	}
	if err := inbound.Process(ctx, net.Network_TCP, &packetConn{packets: [][]byte{{1}}}, nil); err == nil {
		t.Fatal("short handshake accepted")
	}
	relay := RelayInbound{relayBlock: server.blockCipher}
	if err := relay.Process(ctx, net.Network_UDP, &packetConn{packets: [][]byte{make([]byte, 2*AESBlockSize)}}, nil); err != io.EOF {
		t.Fatal("unexpected relay end")
	}
	multi := MultiUserInbound{}
	if err := multi.Process(ctx, net.Network_UDP, &packetConn{packets: [][]byte{{1}}}, nil); err != io.EOF {
		t.Fatal("unexpected multi-user end")
	}
	if s := snapshot(); s.ReplayErrors != 1 || s.AEADErrors != 1 || s.AuthRejected != 1 || s.DecodeErrors != 3 || s.UDP.Clean != 3 || s.TCP.Failed != 1 {
		t.Fatalf("unexpected counters %+v", s)
	}
}

func TestClientDatagramDiagnostics(t *testing.T) {
	ctx, snapshot := WithDiagnostics(context.Background())
	server, client := codecsForTest(t, MethodChaCha20Poly1305)
	dest := net.UDPDestination(net.DomainAddress("test.invalid"), 7)
	packet, err := server.EncodeServerPacket(client.ClientSessionID(), dest, []byte{1})
	if err != nil {
		t.Fatal("packet setup failed")
	}
	bad := bytes.Clone(packet)
	bad[len(bad)-1] ^= 1
	reader := UDPReader{Reader: &packetConn{packets: [][]byte{bad, packet, packet}}, Session: client}
	mb, err := reader.readMultiBuffer(diagnosticsFromContext(ctx))
	if err != nil || mb.Len() != 1 {
		t.Fatal("valid packet lost after drop")
	}
	buf.ReleaseMulti(mb)
	if _, err := reader.readMultiBuffer(diagnosticsFromContext(ctx)); err != io.EOF {
		t.Fatal("replay accepted")
	}
	if s := snapshot(); s.AEADErrors != 1 || s.ReplayErrors != 1 || s.UDP.Clean != 0 {
		t.Fatalf("unexpected counters %+v", s)
	}
}

func TestHeaderBounds(t *testing.T) {
	method, key := methodForTest(t, MethodAES128GCM)
	dest := net.TCPDestination(net.DomainAddress("test.invalid"), 7)
	for _, keys := range [][][]byte{nil, {}} {
		if _, err := NewUDPPacketCodec(method, keys); err != ErrBadKey {
			t.Fatal("missing UDP key accepted")
		}
		if _, err := WriteTCPRequest(io.Discard, method, keys, dest, key, nil); err != ErrBadKey {
			t.Fatal("missing TCP key accepted")
		}
	}
	if _, err := ReadTCPResponse(bytes.NewReader(nil), method, key, nil); err != ErrPacketTooShort {
		t.Fatal("short salt accepted")
	}
	for _, n := range []int{0, RequestHeaderFixedChunkLength + AEADTagSize - 1, RequestHeaderFixedChunkLength + AEADTagSize + 1} {
		if _, err := ReadClientRequestHeaderWithFixed(nil, make([]byte, n)); err != ErrPacketTooShort && err != ErrInvalidRequest {
			t.Fatal("invalid fixed header size accepted")
		}
	}
	session := new(ServerUDPSession)
	if _, err := session.DecryptAESPayload(method, key, 0, 0, nil, nil); err != ErrPacketTooShort {
		t.Fatal("short datagram header accepted")
	}
	max := MaxPacketSize - AddrPortLength(dest) - 2
	var wire bytes.Buffer
	if _, err := WriteTCPRequest(&wire, method, [][]byte{key}, dest, key, make([]byte, max+1)); err != ErrPacketTooLarge || wire.Len() != 0 {
		t.Fatal("oversize header written")
	}
	if _, err := WriteTCPRequest(&wire, method, [][]byte{key}, dest, key, make([]byte, max)); err != nil || wire.Len() == 0 {
		t.Fatal("full header rejected")
	}
}

func TestTruncatedBody(t *testing.T) {
	method, key := methodForTest(t, MethodAES128GCM)
	aead, err := method.NewAEAD(key)
	if err != nil {
		t.Fatal("setup failed")
	}
	var wire bytes.Buffer
	if err := NewStreamWriter(&wire, aead).WriteChunk([]byte{1}); err != nil {
		t.Fatal("chunk setup failed")
	}
	header := wire.Bytes()[:2+AEADTagSize]
	r := NewStreamReader(bytes.NewReader(header), aead)
	if _, err := r.ReadMultiBuffer(); err != io.ErrUnexpectedEOF {
		t.Fatal("missing body treated as clean close")
	}
	r = NewStreamReader(bytes.NewReader(header), aead)
	if _, err := r.Read(make([]byte, 1)); err != io.ErrUnexpectedEOF {
		t.Fatal("missing body treated as clean close")
	}
	if _, err := NewStreamReader(bytes.NewReader(nil), aead).ReadMultiBuffer(); err != io.EOF {
		t.Fatal("clean close treated as truncation")
	}
}

func TestConcurrentServerWriter(t *testing.T) {
	method, key := methodForTest(t, MethodAES128GCM)
	var wire bytes.Buffer
	writer := NewServerStreamWriter(&wire, method, key, key)
	empty := buf.MultiBuffer{buf.New()}
	if err := writer.WriteMultiBuffer(empty); err != nil || empty[0] != nil || wire.Len() != 0 {
		t.Fatal("empty buffer retained or header sent")
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	const count = 16
	for i := range count {
		wg.Go(func() {
			<-start
			if i%2 == 0 {
				if _, err := writer.Write([]byte{1}); err != nil {
					t.Error("write failed")
				}
			} else if err := writer.WriteMultiBuffer(buf.MergeBytes(nil, []byte{1})); err != nil {
				t.Error("buffer write failed")
			}
		})
	}
	wg.Go(func() {
		<-start
		if err := writer.Close(); err != nil {
			t.Error("close failed")
		}
	})
	close(start)
	wg.Wait()
	reader, err := ReadTCPResponse(&wire, method, key, key)
	if err != nil {
		t.Fatal("response setup failed")
	}
	var total int32
	for {
		mb, err := reader.ReadMultiBuffer()
		total += mb.Len()
		buf.ReleaseMulti(mb)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal("interleaved stream")
		}
	}
	if total != count {
		t.Fatalf("got %d bytes", total)
	}
}

func TestConcurrentPacketAcceptance(t *testing.T) {
	for _, name := range []string{MethodAES128GCM, MethodChaCha20Poly1305} {
		t.Run(name, func(t *testing.T) {
			server, client := codecsForTest(t, name)
			dest := net.UDPDestination(net.DomainAddress("test.invalid"), 7)
			packet, err := client.EncodePacket(dest, []byte{1})
			if err != nil {
				t.Fatal("packet setup failed")
			}
			defer packet.Release()
			reply, err := server.EncodeServerPacket(client.ClientSessionID(), dest, []byte{1})
			if err != nil {
				t.Fatal("response setup failed")
			}
			for _, decode := range []func() error{
				func() error { _, err := server.DecodePacket(packet.Bytes()); return err },
				func() error { _, err := client.DecodePacket(reply); return err },
			} {
				const n = 16
				errs := make(chan error, n)
				start := make(chan struct{})
				for range n {
					go func() { <-start; errs <- decode() }()
				}
				close(start)
				accepted := 0
				for range n {
					if err := <-errs; err == nil {
						accepted++
					} else if err != ErrPacketIdNotUnique {
						t.Error("unexpected rejection")
					}
				}
				if accepted != 1 {
					t.Fatalf("accepted %d copies", accepted)
				}
			}
		})
	}
}

type failureLink struct {
	mb          buf.MultiBuffer
	interrupted bool
}

func (l *failureLink) ReadMultiBuffer() (buf.MultiBuffer, error) { return l.mb, io.EOF }
func (l *failureLink) ReadMultiBufferTimeout(time.Duration) (buf.MultiBuffer, error) {
	return l.ReadMultiBuffer()
}

func (l *failureLink) WriteMultiBuffer(mb buf.MultiBuffer) error {
	buf.ReleaseMulti(mb)
	return io.ErrClosedPipe
}
func (l *failureLink) Interrupt() { l.interrupted = true }

func TestFailureCleanup(t *testing.T) {
	reader, writer := new(failureLink), new(failureLink)
	link := &transport.Link{Reader: reader, Writer: writer}
	if err := writeInitialPayload(link, buf.MergeBytes(nil, []byte{1})); !errors.Is(err, io.ErrClosedPipe) || !reader.interrupted || !writer.interrupted {
		t.Fatal("initial write did not interrupt both ends")
	}
	reader.mb = buf.MergeBytes(nil, []byte{1})
	if rest, first := initialBuffers(reader); first != nil || rest != nil || reader.mb[0] != nil {
		t.Fatal("retained first buffer after read failure")
	}
	reader.mb = buf.MergeBytes(nil, []byte{1})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &ServerUDPSession{timer: signal.CancelAfterInactivity(ctx, cancel, time.Hour)}
	handleUDPResponse(s, link, net.Destination{}, nil)
	if reader.mb[0] != nil {
		t.Fatal("retained final response after read failure")
	}
}

func TestUserBinding(t *testing.T) {
	s := new(ServerUDPSession)
	user := new(protocol.MemoryUser)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { s.setUser(user) })
	}
	wg.Wait()
	s.setUser(new(protocol.MemoryUser))
	if s.User != user {
		t.Fatal("first session user replaced")
	}
}

type shortDatagramWriter struct{}

func (shortDatagramWriter) Write(p []byte) (int, error) { return len(p) - 1, nil }

func TestServerPacketBounds(t *testing.T) {
	for _, name := range []string{MethodAES128GCM, MethodChaCha20Poly1305} {
		t.Run(name, func(t *testing.T) {
			server, client := codecsForTest(t, name)
			dest := net.UDPDestination(net.DomainAddress("test.invalid"), 7)
			if _, err := server.EncodeServerPacket(client.ClientSessionID(), dest, make([]byte, buf.Size)); err != ErrPacketTooLarge {
				t.Fatal("server truncated oversized payload")
			}
			w := UDPWriter{Writer: shortDatagramWriter{}, Destination: dest, Session: client}
			mb := buf.MultiBuffer{buf.New(), buf.New()}
			if err := w.WriteMultiBuffer(mb); err != io.ErrShortWrite || mb[1] != nil {
				t.Fatal("short datagram handling failed")
			}
		})
	}
}

func TestStreamDiagnostics(t *testing.T) {
	ctx, snapshot := WithDiagnostics(context.Background())
	d := diagnosticsFromContext(ctx)
	method, key := methodForTest(t, MethodAES128GCM)
	aead, err := method.NewAEAD(key)
	if err != nil {
		t.Fatal("setup failed")
	}
	r := NewStreamReader(bytes.NewReader(make([]byte, 2+AEADTagSize)), aead)
	_, err = r.ReadMultiBuffer()
	recordStreamError(d, err)
	recordStreamError(d, io.ErrUnexpectedEOF)
	recordStreamError(d, io.ErrClosedPipe)
	recordDecodeError(d, ErrSaltNotUnique)
	recordDecodeError(d, errRequestSalt)
	if s := snapshot(); s.AEADErrors != 1 || s.ReplayErrors != 1 || s.AuthRejected != 1 || s.DecodeErrors != 1 {
		t.Fatalf("unexpected counters %+v", s)
	}
}

func TestPacketCommitBindsOneUser(t *testing.T) {
	method, key := methodForTest(t, MethodAES128GCM)
	body, err := method.NewAEAD(key)
	if err != nil {
		t.Fatal("setup failed")
	}
	s := new(ServerUDPSession)
	user := new(protocol.MemoryUser)
	if err := s.acceptPacket(1, body, user, key); err != nil {
		t.Fatal("first commit failed")
	}
	if err := s.acceptPacket(2, body, new(protocol.MemoryUser), key); err != ErrBadKey {
		t.Fatal("session reassigned")
	}
	if err := s.acceptPacket(2, body, user, key); err != nil {
		t.Fatal("rejected packet consumed sequence")
	}
	if err := s.acceptPacket(2, body, user, key); err != ErrPacketIdNotUnique {
		t.Fatal("duplicate commit accepted")
	}
	if s.User != user || s.clientBodyCipher == nil || !bytes.Equal(s.UserPSK, key) {
		t.Fatal("session identity lost")
	}
}
