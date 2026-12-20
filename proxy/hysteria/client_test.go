package hysteria

import (
	"context"
	"io"
	stdnet "net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
	"github.com/xtls/xray-core/transport/pipe"
)

func TestClientRejectsInvalidTarget(t *testing.T) {
	c := &Client{}
	require.Error(t, c.Process(t.Context(), nil, nil))
	ctx := session.ContextWithOutbounds(t.Context(), []*session.Outbound{nil})
	require.Error(t, c.Process(ctx, nil, nil))
	for _, target := range []net.Destination{net.TCPDestination(nil, 80), net.UDPDestination(net.LocalHostIP, 0), net.UnixDestination(net.DomainAddress("/socket"))} {
		ob := &session.Outbound{Target: target}
		ctx := session.ContextWithOutbounds(t.Context(), []*session.Outbound{ob})
		require.Error(t, c.Process(ctx, nil, nil))
		require.Empty(t, ob.Name)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, c.Process(ctx, nil, nil), context.Canceled)
}

type clientDialer struct {
	internet.Dialer
	conn   stat.Connection
	err    error
	cancel context.CancelFunc
}

func (d clientDialer) Dial(context.Context, net.Destination) (stat.Connection, error) {
	if d.cancel != nil {
		d.cancel()
	}
	return d.conn, d.err
}

func testClient(t *testing.T) (*Client, context.Context, *transport.Link, *pipe.Reader) {
	dst := net.TCPDestination(net.LocalHostIP, 443)
	c := &Client{server: protocol.NewServerSpec(dst, nil), policyManager: policy.DefaultManager{}}
	ctx := session.ContextWithOutbounds(t.Context(), []*session.Outbound{{Target: dst}})
	reader, _ := pipe.New()
	downlink, writer := pipe.New(pipe.WithSizeLimit(0))
	return c, ctx, &transport.Link{Reader: reader, Writer: writer}, downlink
}

func TestClientClosesFailedDial(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want error
	}{
		{"partial connection", io.ErrUnexpectedEOF, io.ErrUnexpectedEOF},
		{"cancel during dial", nil, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, base, link, _ := testClient(t)
			ctx, cancel := context.WithCancel(base)
			defer cancel()
			local, peer := stdnet.Pipe()
			defer peer.Close()
			dialer := clientDialer{conn: local, err: tc.err}
			if tc.err == nil {
				dialer.cancel = cancel
			}
			require.ErrorIs(t, c.Process(ctx, link, dialer), tc.want)
			require.ErrorIs(t, local.SetDeadline(time.Time{}), io.ErrClosedPipe)
		})
	}
}

type blockedDownlink struct {
	*pipe.Writer
	started, finished chan struct{}
}

func (w *blockedDownlink) WriteMultiBuffer(mb buf.MultiBuffer) error {
	close(w.started)
	defer close(w.finished)
	return w.Writer.WriteMultiBuffer(mb)
}

func TestClientCancelWithBlockedResponse(t *testing.T) {
	c, base, link, reader := testClient(t)
	ctx, cancel := context.WithTimeout(base, 5*time.Second)
	defer cancel()
	local, peer := stdnet.Pipe()
	defer peer.Close()
	deadline, _ := ctx.Deadline()
	require.NoError(t, peer.SetDeadline(deadline))
	// Fill the downlink so the next response cannot finish writing.
	require.NoError(t, link.Writer.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte("x"))}))
	w := &blockedDownlink{link.Writer.(*pipe.Writer), make(chan struct{}), make(chan struct{})}
	defer w.Interrupt()
	link.Writer = w
	done := make(chan error, 1)
	go func() { done <- c.Process(ctx, link, clientDialer{conn: local}) }()
	_, err := ReadTCPRequest(peer)
	require.NoError(t, err)
	require.NoError(t, WriteTCPResponse(peer, true, ""))
	_, err = peer.Write([]byte("response"))
	require.NoError(t, err)
	select {
	case <-w.started:
	case <-ctx.Done():
		t.Fatal("response did not reach the full downlink")
	}
	cancel()
	select {
	case err = <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("client did not exit on cancellation")
	}
	select {
	case <-w.finished:
	case <-time.After(5 * time.Second):
		t.Fatal("downlink write was left blocked")
	}
	mb, err := reader.ReadMultiBuffer()
	require.NoError(t, err)
	defer buf.ReleaseMulti(mb)
	require.Equal(t, "x", mb.String())
	_, err = peer.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
}

type blockedDatagram struct {
	resume chan struct{}
	closes int
}

func (d *blockedDatagram) Write(p []byte) (int, error) {
	<-d.resume
	return len(p), nil
}

func (d *blockedDatagram) Close() error {
	d.closes++
	return nil
}

func TestUDPWriterStopDuringWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &blockedDatagram{resume: make(chan struct{})}
		w := &UDPWriter{writer: d}
		done := make(chan error, 1)
		go func() { done <- w.SendMessage(&UDPMessage{Addr: "a:53", FragCount: 1, Data: []byte("x")}) }()
		synctest.Wait()
		w.stop()
		require.Zero(t, d.closes)
		close(d.resume)
		require.NoError(t, <-done)
		w.stop()
		require.Equal(t, 1, d.closes)
	})
}

func TestUDPWriterStop(t *testing.T) {
	w := &UDPWriter{writer: io.Discard, addr: "a:53"}
	b := buf.New()
	b.UDP = &net.Destination{Network: net.Network_UDP, Port: 53}
	require.Error(t, w.WriteMultiBuffer(buf.MultiBuffer{b}))
	require.Nil(t, b.UDP)
	msg := &UDPMessage{Addr: "a:53", FragCount: 1, Data: []byte("hello")}
	require.ErrorIs(t, (&UDPWriter{writer: shortWriter{}}).SendMessage(msg), io.ErrShortWrite)
	var group sync.WaitGroup
	for range 8 {
		group.Go(func() {
			if err := w.SendMessage(msg); err != nil && err != io.ErrClosedPipe {
				t.Errorf("send returned %v", err)
			}
		})
	}
	w.stop()
	group.Wait()
	require.ErrorIs(t, w.SendMessage(msg), io.ErrClosedPipe)
}

type packetQueue [][]byte

func (q *packetQueue) Read(p []byte) (int, error) {
	if len(*q) == 0 {
		return 0, io.EOF
	}
	b := (*q)[0]
	*q = (*q)[1:]
	return copy(p, b), nil
}

func TestUDPFrameDiagnostics(t *testing.T) {
	ctx, snapshot := WithDiagnostics(t.Context())
	q := packetQueue{{0}, make([]byte, maxUDPFrame+1)}
	add := func(addr string, id, count uint8, data string) {
		msg := UDPMessage{Addr: addr, FragID: id, FragCount: count, Data: []byte(data)}
		b := make([]byte, msg.Size())
		require.Equal(t, len(b), msg.Serialize(b))
		q = append(q, b)
	}
	add(":53", 0, 1, "x")
	add("a:53", 0, 2, "abc")
	add("a:53", 1, 2, "de")
	add("a:53", 1, 2, "cd")
	add("a:53", 0, 2, "ab")
	r := &UDPReader{reader: &q, df: &Defragger{}, diag: diagnosticsFromContext(ctx)}
	var data [4]byte
	n, addr, err := r.ReadFrom(data[:])
	require.NoError(t, err)
	require.Equal(t, "a:53", addr.NetAddr())
	require.Equal(t, "abcd", string(data[:n]))
	_, _, err = r.ReadFrom(data[:])
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, DiagnosticSnapshot{FrameErrors: 4}, snapshot())
}
