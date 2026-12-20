package trojan

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/transport/internet/stat"
)

type handshakeConn struct {
	stat.Connection
	input *bytes.Reader
}

func (c *handshakeConn) Read(p []byte) (int, error)    { return c.input.Read(p) }
func (*handshakeConn) SetReadDeadline(time.Time) error { return nil }
func (*handshakeConn) RemoteAddr() net.Addr            { return nil }

func TestTrojanDiagnostics(t *testing.T) {
	ctx, snapshot := WithDiagnostics(context.Background())
	if diagnosticsFromContext(context.Background()) != nil {
		t.Fatal("enabled by default")
	}
	isolated, other := WithDiagnostics(ctx)
	server := &Server{policyManager: policy.DefaultManager{}, validator: new(Validator)}
	for _, data := range [][]byte{{1}, append(make([]byte, 56), crlf...)} {
		if err := server.Process(ctx, net.Network_TCP, &handshakeConn{input: bytes.NewReader(data)}, nil); err == nil {
			t.Fatal("invalid handshake accepted")
		}
	}
	key := make([]byte, 56)
	if err := server.validator.Add(&protocol.MemoryUser{Account: &MemoryAccount{Key: key}}); err != nil {
		t.Fatal("user setup failed")
	}
	conn := &handshakeConn{input: bytes.NewReader(append(key, crlf...))}
	if err := server.Process(ctx, net.Network_TCP, conn, nil); err == nil {
		t.Fatal("truncated authenticated handshake accepted")
	}
	s := snapshot()
	if s.AuthRejected != 1 || s.DecodeErrors != 2 || s.TCP.Failed != 3 || s.TCP.Clean != 0 || s.UDP.Failed != 0 {
		t.Fatalf("unexpected counters %+v", s)
	}
	if other().TCP.Failed != 0 || diagnosticsFromContext(isolated) == diagnosticsFromContext(ctx) {
		t.Fatal("diagnostic contexts shared state")
	}
	s.AuthRejected = 0
	if snapshot().AuthRejected != 1 {
		t.Fatal("snapshot aliases collector")
	}
}

type shortWriter struct{ calls int }

func (w *shortWriter) Write(p []byte) (int, error) { w.calls++; return len(p) - 1, nil }

func TestTrojanShortWrite(t *testing.T) {
	w := new(shortWriter)
	dest := net.UDPDestination(net.DomainAddress("test.invalid"), 7)
	cw := &ConnWriter{Writer: w, Target: dest, Account: &MemoryAccount{Key: make([]byte, 56)}}
	if _, err := cw.Write([]byte{1}); !errors.Is(err, io.ErrShortWrite) || cw.headerSent {
		t.Fatal("short header marked as sent")
	}
	pw := &PacketWriter{Writer: w, Target: dest}
	mb := buf.MultiBuffer{buf.New(), buf.New()}
	if err := pw.WriteMultiBuffer(mb); !errors.Is(err, io.ErrShortWrite) || w.calls != 2 {
		t.Fatal("short packet was silently accepted or retried")
	}
	if mb[0] != nil || mb[1] != nil {
		t.Fatal("packet buffers retained on error")
	}
}

func TestTrojanTruncatedDatagram(t *testing.T) {
	var wire bytes.Buffer
	w := &PacketWriter{Writer: &wire}
	dest := net.UDPDestination(net.DomainAddress("test.invalid"), 7)
	if _, err := w.writePacket([]byte{1, 2}, dest); err != nil {
		t.Fatal("write failed")
	}
	for n := wire.Len() - 6; n < wire.Len(); n++ {
		r := PacketReader{Reader: bytes.NewReader(wire.Bytes()[:n])}
		mb, err := r.ReadMultiBuffer()
		if !errors.Is(err, io.ErrUnexpectedEOF) || len(mb) != 0 {
			t.Fatalf("truncation not detected at %d", n)
		}
	}
	r := &ConnReader{Reader: bytes.NewReader(nil)}
	if mb, err := r.ReadMultiBuffer(); err == nil || mb != nil {
		t.Fatal("header failure returned an empty buffer")
	}
}
