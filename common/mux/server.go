package mux

import (
	"context"
	"io"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/pipe"
)

type Server struct {
	dispatcher routing.Dispatcher
}

// NewServer creates a new mux.Server.
func NewServer(ctx context.Context) *Server {
	s := &Server{}
	core.RequireFeatures(ctx, func(d routing.Dispatcher) {
		s.dispatcher = d
	})
	return s
}

// Type implements common.HasType.
func (s *Server) Type() interface{} {
	return s.dispatcher.Type()
}

// Dispatch implements routing.Dispatcher
func (s *Server) Dispatch(ctx context.Context, dest net.Destination) (*transport.Link, error) {
	if dest.Address != muxCoolAddress {
		return s.dispatcher.Dispatch(ctx, dest)
	}

	opts := pipe.OptionsFromContext(ctx)
	uplinkReader, uplinkWriter := pipe.New(opts...)
	downlinkReader, downlinkWriter := pipe.New(opts...)

	_, err := NewServerWorker(ctx, s.dispatcher, &transport.Link{
		Reader: uplinkReader,
		Writer: downlinkWriter,
	})
	if err != nil {
		return nil, err
	}

	return &transport.Link{Reader: downlinkReader, Writer: uplinkWriter}, nil
}

// DispatchLink implements routing.Dispatcher
func (s *Server) DispatchLink(ctx context.Context, dest net.Destination, link *transport.Link) error {
	if dest.Address != muxCoolAddress {
		return s.dispatcher.DispatchLink(ctx, dest, link)
	}
	worker, err := NewServerWorker(ctx, s.dispatcher, link)
	if err != nil {
		return err
	}
	<-worker.WaitClosed()
	return nil
}

// Start implements common.Runnable.
func (s *Server) Start() error {
	return nil
}

// Close implements common.Closable.
func (s *Server) Close() error {
	return nil
}

type ServerWorker struct {
	dispatcher     routing.Dispatcher
	link           *transport.Link
	sessionManager *SessionManager
	ctx            context.Context
	cancel         context.CancelFunc
}

func NewServerWorker(ctx context.Context, d routing.Dispatcher, link *transport.Link) (*ServerWorker, error) {
	ctx, cancel := context.WithCancel(ctx)
	syncedLink := &transport.Link{
		Reader: link.Reader,
		Writer: &boundedWriter{writer: link.Writer, cancel: cancel},
	}
	worker := &ServerWorker{
		dispatcher:     d,
		link:           syncedLink,
		sessionManager: NewSessionManager(),
		ctx:            ctx,
		cancel:         cancel,
	}
	if inbound := session.InboundFromContext(ctx); inbound != nil {
		inbound.CanSpliceCopy = 3
	}
	go worker.run(ctx)
	go worker.sessionManager.monitor(ctx, cancel, syncedLink, time.Minute)
	return worker, nil
}

func handle(ctx context.Context, s *Session, output buf.Writer) {
	writer := NewResponseWriter(s.ID, output, s.transferType)
	input := s.input
	if s.XUDP != nil {
		input = xudpReader{s}
	}
	if err := buf.Copy(input, writer); err != nil {
		errors.LogInfoInner(ctx, err, "session ", s.ID, " ends.")
		writer.hasError = true
	}

	writer.Close()
	s.Close(false)
}

func (w *ServerWorker) ActiveConnections() uint32 {
	return uint32(w.sessionManager.Size())
}

func (w *ServerWorker) Closed() bool {
	return w.ctx.Err() != nil
}

func (w *ServerWorker) WaitClosed() <-chan struct{} {
	return w.ctx.Done()
}

func (w *ServerWorker) Close() error {
	w.cancel()
	return nil
}

func (w *ServerWorker) handleStatusKeepAlive(meta *FrameMetadata, reader *buf.BufferedReader) error {
	if meta.Option.Has(OptionData) {
		return buf.Copy(NewStreamReader(reader), buf.Discard)
	}
	return nil
}

func (w *ServerWorker) handleStatusNew(ctx context.Context, meta *FrameMetadata, reader *buf.BufferedReader) error {
	ctx = session.SubContextFromMuxInbound(ctx)
	if meta.Inbound != nil && meta.Inbound.Source.IsValid() && meta.Inbound.Local.IsValid() {
		if inbound := session.InboundFromContext(ctx); inbound != nil {
			newInbound := *inbound
			newInbound.Source = meta.Inbound.Source
			newInbound.Local = meta.Inbound.Local
			ctx = session.ContextWithInbound(ctx, &newInbound)
		}
	}
	errors.LogInfo(ctx, "received request for ", meta.Target)
	{
		msg := &log.AccessMessage{
			To:     meta.Target,
			Status: log.AccessAccepted,
			Reason: "",
		}
		if inbound := session.InboundFromContext(ctx); inbound != nil && inbound.Source.IsValid() {
			msg.From = inbound.Source
			msg.Email = inbound.User.Email
		}
		ctx = log.ContextWithAccessMessage(ctx, msg)
	}

	if network := session.AllowedNetworkFromContext(ctx); network != net.Network_Unknown {
		if meta.Target.Network != network {
			return errors.New("unexpected network ", meta.Target.Network) // it will break the whole Mux connection
		}
	}

	if meta.GlobalID != [8]byte{} { // MUST ignore empty Global ID
		mb, err := NewPacketReader(reader, &meta.Target).ReadMultiBuffer()
		if err != nil {
			return err
		}
		return w.handleXUDP(ctx, meta, mb)
	}

	link, err := w.dispatcher.Dispatch(ctx, meta.Target)
	if err != nil {
		if meta.Option.Has(OptionData) {
			buf.Copy(NewStreamReader(reader), buf.Discard)
		}
		return errors.New("failed to dispatch request.").Base(err)
	}
	s := &Session{
		input:        link.Reader,
		output:       &boundedWriter{writer: link.Writer},
		parent:       w.sessionManager,
		ID:           meta.SessionID,
		transferType: protocol.TransferTypeStream,
	}
	if meta.Target.Network == net.Network_UDP {
		s.transferType = protocol.TransferTypePacket
	}
	if !w.sessionManager.Add(s) {
		s.Close(false)
		return errors.New("failed to add new session")
	}
	go handle(ctx, s, w.link.Writer)
	if !meta.Option.Has(OptionData) {
		return nil
	}

	rr := s.NewReader(reader, &meta.Target)
	err = buf.Copy(rr, s.output)

	if err != nil && buf.IsWriteError(err) {
		s.Close(false)
		return buf.Copy(rr, buf.Discard)
	}
	return err
}

// The first packet is written before registration, so manager shutdown cannot
// interrupt it. Do not publish a link whose cancellation callback has started.
func writeFirstXUDP(ctx context.Context, output buf.Writer, mb buf.MultiBuffer) error {
	stop := context.AfterFunc(ctx, func() { _ = common.Interrupt(output) })
	err := output.WriteMultiBuffer(mb)
	if !stop() {
		return ctx.Err()
	}
	return err
}

// handleXUDP takes ownership of the first packet, including on early returns.
func (w *ServerWorker) handleXUDP(ctx context.Context, meta *FrameMetadata, mb buf.MultiBuffer) error {
	XUDPManager.Lock()
	x := XUDPManager.Map[meta.GlobalID]
	if x == nil {
		x = &XUDP{GlobalID: meta.GlobalID}
		XUDPManager.Map[meta.GlobalID] = x
		XUDPManager.Unlock()
	} else {
		if x.Status == Initializing { // nearly impossible
			XUDPManager.Unlock()
			buf.ReleaseMulti(mb)
			errors.LogWarningInner(ctx, errors.New("conflict"), "XUDP hit ", meta.GlobalID)
			// It's not a good idea to return an err here, so just let client wait.
			// Client will receive an End frame after sending a Keep frame.
			return nil
		}
		x.Status = Initializing
		XUDPManager.Unlock()
		x.Mux.detachXUDP()
		b := buf.New()
		b.Write(mb[0].Bytes())
		b.UDP = mb[0].UDP
		err := writeFirstXUDP(ctx, x.Mux.output, mb)
		if err != nil {
			x.Interrupt()
			mb = buf.MultiBuffer{b}
		} else {
			b.Release()
			mb = nil
		}
		errors.LogInfoInner(ctx, err, "XUDP hit ", meta.GlobalID)
	}
	// Only this handler owns the initializing entry until addXUDP.
	discardClaim := func() {
		XUDPManager.Lock()
		delete(XUDPManager.Map, x.GlobalID)
		XUDPManager.Unlock()
	}
	s := &Session{
		parent:       w.sessionManager,
		ID:           meta.SessionID,
		transferType: protocol.TransferTypePacket,
		XUDP:         x,
	}
	if mb != nil {
		if err := ctx.Err(); err != nil {
			discardClaim()
			buf.ReleaseMulti(mb)
			return err
		}
		ctx = session.ContextWithTimeoutOnly(ctx, true)
		// Actually, it won't return an error in Xray-core's implementations.
		link, err := w.dispatcher.Dispatch(ctx, meta.Target)
		if err != nil {
			discardClaim()
			buf.ReleaseMulti(mb)
			err = errors.New("XUDP new ", meta.GlobalID).Base(errors.New("failed to dispatch request to ", meta.Target).Base(err))
			return err // it will break the whole Mux connection
		}
		s.input, s.output = link.Reader, &boundedWriter{writer: link.Writer}
		if err := writeFirstXUDP(ctx, s.output, mb); err != nil {
			discardClaim()
			_ = common.Interrupt(s.input)
			_ = common.Interrupt(s.output)
			if ctx.Err() != nil {
				return ctx.Err()
			}
			closing := NewResponseWriter(s.ID, w.link.Writer, s.transferType)
			closing.hasError = true
			return closing.Close()
		}
		errors.LogInfoInner(ctx, err, "XUDP new ", meta.GlobalID)
	} else {
		s.input, s.output = x.Mux.input, x.Mux.output
	}
	if !w.sessionManager.addXUDP(s) {
		s.Close(false)
		return errors.New("failed to add new session")
	}
	go handle(ctx, s, w.link.Writer)
	return nil
}

func (w *ServerWorker) handleStatusKeep(meta *FrameMetadata, reader *buf.BufferedReader) error {
	if !meta.Option.Has(OptionData) {
		return nil
	}

	s, found := w.sessionManager.Get(meta.SessionID)
	if !found {
		diagnostics.missingSessions.Add(1)
		// Notify remote peer to close this session.
		closingWriter := NewResponseWriter(meta.SessionID, w.link.Writer, protocol.TransferTypeStream)
		closingWriter.Close()

		return buf.Copy(NewStreamReader(reader), buf.Discard)
	}

	rr := s.NewReader(reader, &meta.Target)
	output := s.output
	if s.XUDP != nil {
		output = xudpWriter{s}
	}
	err := buf.Copy(rr, output)

	if err != nil && buf.IsWriteError(err) {
		errors.LogInfoInner(context.Background(), err, "failed to write to downstream writer. closing session ", s.ID)
		s.Close(false)
		return buf.Copy(rr, buf.Discard)
	}

	return err
}

func (w *ServerWorker) handleStatusEnd(meta *FrameMetadata, reader *buf.BufferedReader) error {
	if s, found := w.sessionManager.Get(meta.SessionID); found {
		s.Close(false)
	}
	if meta.Option.Has(OptionData) {
		return buf.Copy(NewStreamReader(reader), buf.Discard)
	}
	return nil
}

func (w *ServerWorker) handleFrame(ctx context.Context, reader *buf.BufferedReader) error {
	var meta FrameMetadata
	err := meta.Unmarshal(reader, session.IsReverseMuxFromContext(ctx))
	if err != nil {
		return errors.New("failed to read metadata").Base(err)
	}

	switch meta.SessionStatus {
	case SessionStatusKeepAlive:
		err = w.handleStatusKeepAlive(&meta, reader)
	case SessionStatusEnd:
		err = w.handleStatusEnd(&meta, reader)
	case SessionStatusNew:
		err = w.handleStatusNew(session.ContextWithIsReverseMux(ctx, false), &meta, reader)
	case SessionStatusKeep:
		err = w.handleStatusKeep(&meta, reader)
	default:
		status := meta.SessionStatus
		return errors.New("unknown status: ", status)
	}

	if err != nil {
		return errors.New("failed to process data").Base(err)
	}
	return nil
}

func (w *ServerWorker) run(ctx context.Context) {
	defer w.cancel()

	reader := &buf.BufferedReader{Reader: w.link.Reader}
	defer func() { buf.ReleaseMulti(reader.Buffer) }()

	for {
		select {
		case <-ctx.Done():
			return
		default:
			err := w.handleFrame(ctx, reader)
			if err != nil {
				if errors.Cause(err) != io.EOF {
					errors.LogInfoInner(ctx, err, "unexpected EOF")
				}
				return
			}
		}
	}
}
