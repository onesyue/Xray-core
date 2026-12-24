package mux

import (
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/pipe"
)

// A full pipe keeps one write blocked until the reader drains or is interrupted.
func fullPipe(t *testing.T) (*pipe.Reader, *pipe.Writer) {
	t.Helper()
	r, w := pipe.New(pipe.WithSizeLimit(0))
	if err := w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte{1})}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Interrupt)
	return r, w
}

func TestStalledSubstream(t *testing.T) {
	for _, side := range []string{"client", "server"} {
		t.Run(side, func(t *testing.T) {
			testWorker(t, func(t *testing.T) {
				m := NewSessionManager()
				defer closeTestResource(t, m)
				_, blocked := fullPipe(t)
				s := m.Allocate(&ClientStrategy{}, nil, blocked)
				var dst buf.MultiBufferContainer
				defer closeTestResource(t, &dst)
				peer := m.Allocate(&ClientStrategy{}, nil, &dst)
				link := transport.Link{Writer: buf.Discard}
				process := (&ClientWorker{sessionManager: m, link: link}).handleStatusKeep
				if side == "server" {
					process = (&ServerWorker{sessionManager: m, link: &link}).handleStatusKeep
				}

				// A partial delivery failure must drain only this frame.
				first, rest, next := buf.New(), buf.New(), buf.New()
				copy(first.Extend(3), []byte{32, 1, 1})
				rest.Extend(buf.Size)
				copy(next.Extend(3), []byte{0, 1, 3})
				reader := &buf.BufferedReader{Buffer: buf.MultiBuffer{first, rest, next}}
				result := make(chan error, 1)
				go func() {
					for _, id := range []uint16{s.ID, peer.ID} {
						if err := process(&FrameMetadata{SessionID: id, Option: OptionData}, reader); err != nil {
							result <- err
							return
						}
					}
					result <- nil
				}()
				synctest.Wait()
				if m.Size() != 2 || blocked.Len() != 1 {
					t.Fatal("transient backpressure lost a session")
				}
				time.Sleep(writeTimeout)
				synctest.Wait()
				select {
				case err := <-result:
					if err != nil || dst.Len() != 1 || dst.MultiBuffer[0].Byte(0) != 3 {
						t.Fatalf("following frame lost: %v", err)
					}
				default:
					t.Fatal("stalled write still blocks the next session")
				}
				if first.Cap() != 0 || rest.Cap() != 0 || blocked.Len() != 0 || !s.done.Done() || peer.done.Done() || m.Size() != 1 {
					t.Fatal("stall did not release just the affected session and buffers")
				}
			})
		})
	}
}

func TestCancelBlockedSubstream(t *testing.T) {
	testWorker(t, func(t *testing.T) {
		r, wire := pipe.New()
		defer closeTestResource(t, wire)
		c, err := NewClientWorker(transport.Link{Reader: r, Writer: buf.Discard}, ClientStrategy{})
		if err != nil {
			t.Fatal(err)
		}
		defer closeTestResource(t, c)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ctx = session.ContextWithOutbounds(ctx, []*session.Outbound{{Target: net.TCPDestination(net.LocalHostIP, 1)}})
		in, send := pipe.New()
		defer closeTestResource(t, send)
		_, sink := fullPipe(t)
		// Close on a BufferedWriter waits for its write lock. Interrupt bypasses it.
		out := buf.NewBufferedWriter(sink)
		if err := out.SetBuffered(false); err != nil {
			t.Fatal(err)
		}
		if !c.Dispatch(ctx, &transport.Link{Reader: in, Writer: &buf.EndpointOverrideWriter{Writer: out}}) {
			t.Fatal("dispatch failed")
		}
		b := buf.New()
		b.Extend(1)[0] = 1
		w := NewResponseWriter(1, wire, protocol.TransferTypeStream)
		if err := w.WriteMultiBuffer(buf.MultiBuffer{b}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		cancel()
		synctest.Wait()
		if b.Cap() != 0 || sink.Len() != 0 || c.ActiveConnections() != 0 || c.Closed() {
			t.Fatal("cancellation did not promptly release the blocked session")
		}
	})
}

type closingWriter struct {
	manager  *SessionManager
	unlocked bool
}

func (w *closingWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	buf.ReleaseMulti(mb)
	return io.ErrClosedPipe
}

func (w *closingWriter) Close() error {
	if !w.manager.TryLock() {
		return io.ErrClosedPipe
	}
	w.unlocked = true
	w.manager.Unlock()
	return nil
}

func TestCloseOutsideManagerLock(t *testing.T) {
	for _, whole := range []bool{false, true} {
		m := NewSessionManager()
		w := &closingWriter{manager: m}
		s := m.Allocate(&ClientStrategy{}, nil, w)
		if whole {
			closeTestResource(t, m)
		} else {
			_ = s.Close(false)
		}
		if !w.unlocked || m.Size() != 0 {
			t.Errorf("output closed under manager lock (whole=%t)", whole)
		}
	}
}

type singleDispatcher struct {
	routing.Dispatcher
	link *transport.Link
}

func (d singleDispatcher) Dispatch(context.Context, net.Destination) (*transport.Link, error) {
	return d.link, nil
}

func TestStalledSharedWriter(t *testing.T) {
	testWorker(t, func(t *testing.T) {
		r, wire := pipe.New()
		defer closeTestResource(t, wire)
		_, sink := fullPipe(t)
		in, send := pipe.New()
		defer closeTestResource(t, send)
		d := singleDispatcher{link: &transport.Link{Reader: in, Writer: buf.Discard}}
		w, err := NewServerWorker(t.Context(), d, &transport.Link{Reader: r, Writer: sink})
		if err != nil {
			t.Fatal(err)
		}
		defer closeTestResource(t, w)
		request := NewWriter(1, net.TCPDestination(net.LocalHostIP, 1), wire, protocol.TransferTypeStream, [8]byte{}, nil)
		if err := request.WriteMultiBuffer(nil); err != nil {
			t.Fatal(err)
		}
		b := buf.New()
		b.Extend(1)[0] = 1
		if err := send.WriteMultiBuffer(buf.MultiBuffer{b}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if w.ActiveConnections() != 1 || w.Closed() {
			t.Fatal("session missing before timeout")
		}
		time.Sleep(writeTimeout)
		synctest.Wait()
		if !w.SessionSnapshot().Closed || w.ActiveConnections() != 0 || b.Cap() != 0 || sink.Len() != 0 {
			t.Fatal("stalled transport retained worker resources")
		}
	})
}

func TestXUDPFirstWriteCancellation(t *testing.T) {
	for _, reuse := range []bool{false, true} {
		name := "new"
		if reuse {
			name = "handoff"
		}
		t.Run(name, func(t *testing.T) {
			testWorker(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				in, peer := pipe.New()
				defer closeTestResource(t, peer)
				_, sink := fullPipe(t)
				d := singleDispatcher{link: &transport.Link{Reader: in, Writer: sink}}
				m := NewSessionManager()
				defer closeTestResource(t, m)
				w := ServerWorker{dispatcher: d, sessionManager: m, link: &transport.Link{Writer: buf.Discard}}
				meta := FrameMetadata{SessionID: 2, GlobalID: [8]byte{5}, Target: net.UDPDestination(net.LocalHostIP, 1)}
				if reuse {
					x := &XUDP{GlobalID: meta.GlobalID}
					XUDPManager.Lock()
					XUDPManager.Map[x.GlobalID] = x
					XUDPManager.Unlock()
					if !m.addXUDP(&Session{ID: 1, XUDP: x, input: in, output: &boundedWriter{writer: sink}}) {
						t.Fatal("registration failed")
					}
				}
				defer func() {
					XUDPManager.Lock()
					delete(XUDPManager.Map, meta.GlobalID)
					XUDPManager.Unlock()
				}()
				packet := buf.New()
				packet.Extend(1)[0] = 1
				done := make(chan struct{})
				go func() {
					defer close(done)
					_ = w.handleXUDP(ctx, &meta, buf.MultiBuffer{packet})
				}()
				synctest.Wait()
				cancel()
				synctest.Wait()
				select {
				case <-done:
				default:
					sink.Interrupt()
					t.Fatal("unregistered first write ignored cancellation")
				}
				XUDPManager.Lock()
				_, exists := XUDPManager.Map[meta.GlobalID]
				XUDPManager.Unlock()
				if exists || m.Size() != 0 || packet.Cap() != 0 || sink.Len() != 0 {
					t.Fatal("canceled XUDP claim retained ownership")
				}
				if err := peer.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte{1})}); err != io.ErrClosedPipe {
					t.Fatalf("canceled packet reader remained open: %v", err)
				}
			})
		})
	}
}

func TestBufferedCloseBound(t *testing.T) {
	for _, whole := range []bool{false, true} {
		name := "graceful"
		if whole {
			name = "shutdown"
		}
		t.Run(name, func(t *testing.T) {
			testWorker(t, func(t *testing.T) {
				m := NewSessionManager()
				_, sink := fullPipe(t)
				out := buf.NewBufferedWriter(sink)
				s := m.Allocate(&ClientStrategy{}, nil, out)
				if err := s.output.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte{2})}); err != nil {
					t.Fatal(err)
				}
				exited := make(chan struct{})
				go func() {
					defer close(exited)
					if whole {
						_ = m.Close()
					} else {
						_ = s.Close(false)
					}
				}()
				synctest.Wait()
				if !whole {
					time.Sleep(writeTimeout)
					synctest.Wait()
				}
				select {
				case <-exited:
					if sink.Len() != 0 || m.Size() != 0 {
						t.Fatal("shutdown left a full pipe")
					}
				default:
					sink.Interrupt()
					t.Fatal("shutdown stuck flushing buffered data")
				}
			})
		})
	}
}

func TestWriteTimeoutResetsAfterProgress(t *testing.T) {
	testWorker(t, func(t *testing.T) {
		r, sink := fullPipe(t)
		w := &boundedWriter{writer: sink}
		done := make(chan error, 1)
		for _, want := range []byte{2, 3} {
			go func() {
				done <- w.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte{want})})
			}()
			synctest.Wait()
			time.Sleep(writeTimeout - time.Second)
			mb, err := r.ReadMultiBuffer()
			if err != nil || mb.Len() != 1 || mb[0].Byte(0) != want-1 {
				buf.ReleaseMulti(mb)
				t.Fatalf("premature interruption: %v", err)
			}
			buf.ReleaseMulti(mb)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(2 * writeTimeout)
		closeTestResource(t, w)
		mb, err := r.ReadMultiBuffer()
		defer buf.ReleaseMulti(mb)
		if err != nil || mb.Len() != 1 || mb[0].Byte(0) != 3 {
			t.Fatalf("graceful close lost pending data: %v", err)
		}
	})
}

func TestXUDPStalledContinuation(t *testing.T) {
	testWorker(t, func(t *testing.T) {
		m := NewSessionManager()
		defer closeTestResource(t, m)
		in, peer := pipe.New()
		defer closeTestResource(t, peer)
		_, sink := fullPipe(t)
		x := &XUDP{GlobalID: [8]byte{6}}
		XUDPManager.Lock()
		XUDPManager.Map[x.GlobalID] = x
		XUDPManager.Unlock()
		defer func() {
			XUDPManager.Lock()
			delete(XUDPManager.Map, x.GlobalID)
			XUDPManager.Unlock()
		}()
		s := &Session{ID: 1, XUDP: x, input: in, output: &boundedWriter{writer: sink}, transferType: protocol.TransferTypePacket}
		if !m.addXUDP(s) {
			t.Fatal("registration failed")
		}
		w := ServerWorker{sessionManager: m}
		reader := &buf.BufferedReader{Buffer: buf.MultiBuffer{buf.FromBytes([]byte{0, 1, 2})}}
		done := make(chan error, 1)
		go func() {
			done <- w.handleStatusKeep(&FrameMetadata{SessionID: s.ID, Option: OptionData}, reader)
		}()
		synctest.Wait()
		time.Sleep(writeTimeout)
		synctest.Wait()
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatal("continuation stuck on full packet link")
		}
		XUDPManager.Lock()
		_, exists := XUDPManager.Map[x.GlobalID]
		XUDPManager.Unlock()
		if exists || m.Size() != 0 || sink.Len() != 0 {
			t.Fatal("stalled packet link still eligible for handoff")
		}
		if err := peer.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte{1})}); err != io.ErrClosedPipe {
			t.Fatalf("stalled packet reader remained open: %v", err)
		}
	})
}
