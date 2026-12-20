package hysteria

import (
	"bytes"
	"context"
	go_errors "errors"
	"io"
	"math/rand"
	"sync"

	"github.com/apernet/quic-go"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/common/signal"
	"github.com/xtls/xray-core/common/task"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/hysteria"
	"github.com/xtls/xray-core/transport/internet/stat"
)

type Client struct {
	server        *protocol.ServerSpec
	policyManager policy.Manager
}

func NewClient(ctx context.Context, config *ClientConfig) (*Client, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	v := core.MustFromContext(ctx)
	p := v.GetFeature(policy.ManagerType()).(policy.Manager)

	streamSettings := session.StreamSettingsFromContext(ctx).(*internet.MemoryStreamConfig)
	if _, ok := streamSettings.ProtocolSettings.(*hysteria.Config); !ok {
		return nil, errors.New("not hysteria transport")
	}
	server, err := protocol.NewServerSpecFromPB(config.Server)
	if err != nil {
		return nil, errors.New("failed to get server spec").Base(err)
	}

	return &Client{
		server:        server,
		policyManager: p,
	}, nil
}

func (c *Client) Process(ctx context.Context, link *transport.Link, dialer internet.Dialer) error {
	if err := ctx.Err(); err != nil && !session.TimeoutOnlyFromContext(ctx) {
		return err
	}
	outbounds := session.OutboundsFromContext(ctx)
	if len(outbounds) == 0 {
		return errors.New("target not specified")
	}
	ob := outbounds[len(outbounds)-1]
	if ob == nil || !validTarget(ob.Target) || len(ob.Target.NetAddr()) > MaxAddressLength {
		return errors.New("target not specified")
	}
	if c.server == nil || !validTarget(c.server.Destination) || dialer == nil || link == nil || link.Reader == nil || link.Writer == nil {
		return errors.New("invalid hysteria outbound")
	}
	ob.Name = "hysteria"
	ob.CanSpliceCopy = 3
	target := ob.Target
	diag := diagnosticsFromContext(ctx)

	conn, err := dialer.Dial(hysteria.ContextWithDatagram(ctx, target.Network == net.Network_UDP), c.server.Destination)
	if err != nil {
		return errors.New("failed to find an available destination").Base(err)
	}
	if conn == nil {
		return errors.New("missing hysteria connection")
	}
	if err := ctx.Err(); err != nil && !session.TimeoutOnlyFromContext(ctx) {
		_ = conn.Close()
		return err
	}
	errors.LogInfo(ctx, "tunneling request to ", target, " via ", target.Network, ":", c.server.Destination.NetAddr())

	var newCtx context.Context
	var newCancel context.CancelFunc
	if session.TimeoutOnlyFromContext(ctx) {
		newCtx, newCancel = context.WithCancel(context.Background())
	}

	sessionPolicy := c.policyManager.ForLevel(0)
	ctx, cancel := context.WithCancel(ctx)
	timer := signal.CancelAfterInactivity(ctx, func() {
		cancel()
		if newCancel != nil {
			newCancel()
		}
	}, sessionPolicy.Timeouts.ConnectionIdle)
	defer timer.SetTimeout(0)

	if newCtx != nil {
		ctx = newCtx
	}

	if target.Network == net.Network_TCP {
		defer func() { _ = conn.Close() }()
		requestDone := func() error {
			defer timer.SetTimeout(sessionPolicy.Timeouts.DownlinkOnly)
			bufferedWriter := buf.NewBufferedWriter(buf.NewWriter(conn))
			err := WriteTCPRequest(bufferedWriter, target.NetAddr())
			if err != nil {
				diag.frameError()
				return errors.New("failed to write request").Base(err)
			}
			if err := bufferedWriter.SetBuffered(false); err != nil {
				return err
			}
			return buf.Copy(link.Reader, bufferedWriter, buf.UpdateActivity(timer))
		}

		responseDone := func() error {
			defer timer.SetTimeout(sessionPolicy.Timeouts.UplinkOnly)
			ok, _, err := ReadTCPResponse(conn)
			if err != nil {
				if ctx.Err() == nil {
					diag.frameError()
				}
				return err
			}
			if !ok {
				return errors.New("hysteria request rejected")
			}
			return buf.Copy(buf.NewReader(conn), link.Writer, buf.UpdateActivity(timer))
		}

		responseDoneAndCloseWriter := task.OnSuccess(responseDone, task.Close(link.Writer))
		if err := task.Run(ctx, requestDone, responseDoneAndCloseWriter); err != nil {
			_ = common.Interrupt(link.Reader)
			return errors.New("connection ends").Base(err)
		}

		return nil
	}

	if target.Network == net.Network_UDP {
		iConn := stat.TryUnwrapStatsConn(conn)
		_, ok := iConn.(*hysteria.InterConn)
		if !ok {
			_ = conn.Close()
			return errors.New("udp requires hysteria udp transport")
		}

		writer := &UDPWriter{writer: conn, addr: target.NetAddr(), diag: diag}
		// task.Run may return while the request goroutine is still sending.
		defer writer.stop()
		requestDone := func() error {
			defer timer.SetTimeout(sessionPolicy.Timeouts.DownlinkOnly)

			if err := buf.Copy(link.Reader, writer, buf.UpdateActivity(timer)); err != nil {
				return errors.New("failed to transport all UDP request").Base(err)
			}

			return nil
		}

		responseDone := func() error {
			defer timer.SetTimeout(sessionPolicy.Timeouts.UplinkOnly)

			reader := &UDPReader{
				reader: conn,
				df:     &Defragger{},
				diag:   diag,
			}

			if err := buf.Copy(reader, link.Writer, buf.UpdateActivity(timer)); err != nil {
				return errors.New("failed to transport all UDP response").Base(err)
			}

			return nil
		}

		responseDoneAndCloseWriter := task.OnSuccess(responseDone, task.Close(link.Writer))
		if err := task.Run(ctx, requestDone, responseDoneAndCloseWriter); err != nil {
			_ = common.Interrupt(link.Reader)
			return errors.New("connection ends").Base(err)
		}

		return nil
	}

	return nil
}

func init() {
	common.Must(common.RegisterConfig((*ClientConfig)(nil), func(ctx context.Context, config interface{}) (interface{}, error) {
		return NewClient(ctx, config.(*ClientConfig))
	}))
}

// The longest header has eight fixed bytes and a two-byte address length.
const maxUDPFrame = buf.Size + MaxAddressLength + 10

type UDPWriter struct {
	diag    *diagnosticCounters
	sendMu  sync.Mutex
	mu      sync.Mutex
	writer  io.Writer
	sending bool
	addr    string
	buf     [maxUDPFrame]byte
}

func (w *UDPWriter) stop() {
	w.mu.Lock()
	writer, sending := w.writer, w.sending
	w.writer = nil
	w.mu.Unlock()
	// A blocked datagram write must not hold up cancellation. In that case
	// the sender owns Close, so it cannot race InterConn.Write.
	if !sending {
		_ = common.Close(writer)
	}
}

func (w *UDPWriter) SendMessage(msg *UDPMessage) error {
	w.sendMu.Lock()
	defer w.sendMu.Unlock()
	w.mu.Lock()
	writer := w.writer
	w.sending = writer != nil
	w.mu.Unlock()
	if writer == nil {
		return io.ErrClosedPipe
	}
	defer func() {
		w.mu.Lock()
		w.sending = false
		stopped := w.writer == nil
		w.mu.Unlock()
		if stopped {
			_ = common.Close(writer)
		}
	}()
	msgN := msg.Serialize(w.buf[:])
	if msgN < 0 {
		w.diag.frameError()
		return errors.New("invalid UDP message")
	}
	err := writeFrame(writer, w.buf[:msgN])
	if err == io.ErrShortWrite {
		w.diag.frameError()
	}
	return err
}

func (w *UDPWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	for i, b := range mb {
		if b == nil {
			w.diag.frameError()
			buf.ReleaseMulti(mb[i:])
			return errors.New("missing UDP buffer")
		}
		addr := w.addr
		if b.UDP != nil {
			if b.UDP.Network != net.Network_UDP || !validTarget(*b.UDP) {
				w.diag.frameError()
				buf.ReleaseMulti(mb[i:])
				return errors.New("invalid UDP destination")
			}
			addr = b.UDP.NetAddr()
		}

		msg := &UDPMessage{
			SessionID: 0,
			PacketID:  0,
			FragID:    0,
			FragCount: 1,
			Addr:      addr,
			Data:      b.Bytes(),
		}

		err := w.SendMessage(msg)
		var errTooLarge *quic.DatagramTooLargeError
		if go_errors.As(err, &errTooLarge) {
			msg.PacketID = uint16(rand.Intn(0xFFFF)) + 1
			fMsgs := FragUDPMessage(msg, int(errTooLarge.MaxDatagramPayloadSize))
			if len(fMsgs) == 0 {
				w.diag.frameError()
				buf.ReleaseMulti(mb[i:])
				return err
			}
			for _, fMsg := range fMsgs {
				err := w.SendMessage(&fMsg)
				if err != nil {
					buf.ReleaseMulti(mb[i:])
					return err
				}
			}
		} else if err != nil {
			buf.ReleaseMulti(mb[i:])
			return err
		}

		b.Release()
	}

	return nil
}

type UDPReader struct {
	diag     *diagnosticCounters
	reader   io.Reader
	df       *Defragger
	firstBuf *buf.Buffer
	packet   [maxUDPFrame + 1]byte
}

func (r *UDPReader) ReadFrom(p []byte) (n int, addr *net.Destination, err error) {
	for {
		n, err := r.reader.Read(r.packet[:])
		if err != nil {
			return 0, nil, err
		}
		if n == 0 {
			r.diag.frameError()
			return 0, nil, io.ErrNoProgress
		}
		if n > maxUDPFrame || n < 0 {
			r.diag.frameError()
			continue
		}

		msg, err := ParseUDPMessage(r.packet[:n])
		if err != nil {
			r.diag.frameError()
			continue
		}

		if len(msg.Data) > len(p) || (r.df.matches(msg) && r.df.frags[msg.FragID] == nil && r.df.size > len(p)-len(msg.Data)) {
			r.diag.frameError()
			*r.df = Defragger{}
			continue
		}
		if msg.FragCount > 1 {
			// Only incomplete packets outlive this read.
			msg.Data = bytes.Clone(msg.Data)
		}
		dfMsg := r.df.Feed(msg)
		if dfMsg == nil {
			continue
		}

		dest, err := parseTarget(net.Network_UDP, dfMsg.Addr)
		if err != nil {
			r.diag.frameError()
			continue
		}

		return copy(p, dfMsg.Data), &dest, nil
	}
}

func (r *UDPReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	if r.firstBuf != nil {
		mb := buf.MultiBuffer{r.firstBuf}
		r.firstBuf = nil
		return mb, nil
	}
	b := buf.New()
	b.Resize(0, buf.Size)
	n, addr, err := r.ReadFrom(b.Bytes())
	if err != nil {
		b.Release()
		return nil, err
	}
	b.Resize(0, int32(n))
	b.UDP = addr
	return buf.MultiBuffer{b}, nil
}
