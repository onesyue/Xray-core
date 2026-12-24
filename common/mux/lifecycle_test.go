package mux

import (
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/pipe"
)

// The process logger must not start an asynchronous writer on a channel
// outside the synctest bubble. Restore the default handler after each test.
func testWorker(t *testing.T, run func(*testing.T)) {
	log.RegisterHandler(log.NewLogger(nil))
	defer log.RegisterHandler(log.NewLogger(log.CreateStdoutLogWriter()))
	synctest.Test(t, run)
}

func closeTestResource(t *testing.T, c io.Closer) {
	t.Helper()
	if err := c.Close(); err != nil {
		t.Error(err)
	}
}

type waitingOutbound struct {
	exited chan struct{}
}

func (p waitingOutbound) Process(ctx context.Context, _ *transport.Link, _ internet.Dialer) error {
	defer close(p.exited)
	<-ctx.Done()
	return ctx.Err()
}

func TestIdleClientStopsDialer(t *testing.T) {
	testWorker(t, func(t *testing.T) {
		p := waitingOutbound{exited: make(chan struct{})}
		f := DialingWorkerFactory{Proxy: p}
		w, err := f.Create()
		if err != nil {
			t.Fatal(err)
		}
		defer closeTestResource(t, w)
		time.Sleep(16 * time.Second)
		synctest.Wait()
		select {
		case <-p.exited:
		default:
			t.Error("outbound still waiting for cancellation after idle shutdown")
		}
		if !w.Closed() || !w.SessionSnapshot().Closed {
			t.Fatal("idle client did not shut down")
		}
	})
}

func TestServerCancellationInterruptsBlockedRead(t *testing.T) {
	testWorker(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		r, _ := pipe.New()
		_, out := pipe.New()
		w, err := NewServerWorker(ctx, nil, &transport.Link{Reader: r, Writer: out})
		if err != nil {
			t.Fatal(err)
		}
		defer closeTestResource(t, w)
		in, _ := pipe.New()
		s := w.sessionManager.Allocate(&ClientStrategy{}, in, buf.Discard)
		synctest.Wait()
		cancel()
		synctest.Wait()
		if !w.Closed() || !s.done.Done() || w.ActiveConnections() != 0 {
			t.Fatal("context cancellation left an active session or blocked server")
		}
	})
}

func TestClientSessionCancellationAndIdle(t *testing.T) {
	for _, tc := range []struct {
		name        string
		wrap        func(*pipe.Reader) buf.Reader
		timeoutOnly bool
	}{
		{"pipe", func(r *pipe.Reader) buf.Reader { return r }, false},
		{"timeout", func(r *pipe.Reader) buf.Reader { return &buf.TimeoutWrapperReader{Reader: r} }, false},
		{"endpoint", func(r *pipe.Reader) buf.Reader { return &buf.EndpointOverrideReader{Reader: r} }, false},
		{"timeout only", func(r *pipe.Reader) buf.Reader { return r }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testWorker(t, func(t *testing.T) {
				r, _ := pipe.New()
				w, err := NewClientWorker(transport.Link{Reader: r, Writer: buf.Discard}, ClientStrategy{})
				if err != nil {
					t.Fatal(err)
				}
				defer closeTestResource(t, w)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				ctx = session.ContextWithTimeoutOnly(ctx, tc.timeoutOnly)
				ctx = session.ContextWithOutbounds(ctx, []*session.Outbound{{
					Target: net.UDPDestination(net.LocalHostIP, 1),
				}})
				input, peer := pipe.New()
				defer closeTestResource(t, peer)
				_, sink := pipe.New()
				defer closeTestResource(t, sink)
				go func() {
					if !w.Dispatch(ctx, &transport.Link{Reader: tc.wrap(input), Writer: &buf.EndpointOverrideWriter{Writer: sink}}) {
						t.Error("dispatch failed")
					}
				}()
				time.Sleep(16 * time.Second)
				synctest.Wait()
				s, ok := w.sessionManager.Get(1)
				if !ok || s.transferType != protocol.TransferTypePacket || w.Closed() {
					t.Fatal("active packet session lost during idle check")
				}
				cancel()
				synctest.Wait()
				if tc.timeoutOnly {
					if s.done.Done() {
						t.Fatal("parent cancellation ended a timeout-only session")
					}
					closeTestResource(t, peer)
					synctest.Wait()
				}
				if !s.done.Done() || w.ActiveConnections() != 0 {
					t.Fatal("session still active after cancellation or EOF")
				}
				time.Sleep(16 * time.Second)
				synctest.Wait()
				if w.Closed() {
					t.Fatal("closed during an interval that started with an active session")
				}
				time.Sleep(16 * time.Second)
				synctest.Wait()
				if !w.Closed() {
					t.Fatal("client remained open after a full idle interval")
				}
				if err := sink.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte{1})}); err != io.ErrClosedPipe {
					t.Fatalf("output pipe still writable: %v", err)
				}
				if err := peer.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte{1})}); err != io.ErrClosedPipe {
					t.Fatalf("input pipe still writable: %v", err)
				}
			})
		})
	}
}

func TestSessionIDOwnership(t *testing.T) {
	m := NewSessionManager()
	defer closeTestResource(t, m)
	first := m.Allocate(&ClientStrategy{}, nil, nil)
	duplicate := &Session{ID: first.ID, parent: m}
	if m.Add(duplicate) {
		t.Fatal("duplicate session replaced live owner")
	}
	_ = duplicate.Close(false)
	if got, ok := m.Get(first.ID); !ok || got != first || m.Count() != 1 {
		t.Fatal("failed registration changed live session")
	}
	if NewSessionManager().Add(first) {
		t.Fatal("a second manager accepted a live session")
	}
	m.count = 1<<16 - 1
	zero := m.Allocate(&ClientStrategy{}, nil, nil)
	next := m.Allocate(&ClientStrategy{}, nil, nil)
	if zero == nil || zero.ID != 0 || next == nil || next.ID == first.ID || m.Size() != 3 || m.Count() != 1<<16+1 {
		t.Fatal("session ID rollover displaced a live session")
	}
	_ = first.Close(false)
	if m.Add(first) {
		t.Fatal("re-registered a closed session")
	}
}

func TestXUDPDetachedReader(t *testing.T) {
	testWorker(t, func(t *testing.T) {
		in, peer := pipe.New()
		defer closeTestResource(t, peer)
		m := NewSessionManager()
		defer closeTestResource(t, m)
		x := &XUDP{}
		attach := func() *Session {
			s := &Session{ID: 1, XUDP: x, input: &buf.TimeoutWrapperReader{Reader: in}, transferType: protocol.TransferTypePacket}
			if !m.addXUDP(s) {
				t.Fatal("could not register packet session")
			}
			return s
		}

		// The handler can start late or resume after a blocked write.
		old := attach()
		old.detachXUDP()
		current := attach()
		if err := peer.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte{1})}); err != nil {
			t.Fatal(err)
		}
		mb, err := (xudpReader{old}).ReadMultiBuffer()
		buf.ReleaseMulti(mb)
		if err != io.EOF {
			t.Fatal("detached reader consumed the next owner's data")
		}
		mb, err = (xudpReader{current}).ReadMultiBuffer()
		defer buf.ReleaseMulti(mb)
		if err != nil || mb.Len() != 1 {
			t.Fatalf("packet lost after handoff: %v", err)
		}

		exited := make(chan struct{})
		go func() {
			handle(t.Context(), current, buf.Discard)
			close(exited)
		}()
		synctest.Wait()
		current.detachXUDP()
		next := attach()
		synctest.Wait()
		select {
		case <-exited:
		default:
			t.Fatal("detached handler still blocked on read")
		}
		if err := peer.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes([]byte{2})}); err != nil {
			t.Fatal(err)
		}
		mb, err = (xudpReader{next}).ReadMultiBuffer()
		defer buf.ReleaseMulti(mb)
		if err != nil || mb.Len() != 1 {
			t.Fatalf("stop signal escaped to next owner: %v", err)
		}
	})
}

// A packet is already being delivered when the old session is detached.
type pendingPacket struct {
	*pipe.Reader
	release     chan struct{}
	interrupted chan struct{}
}

func (p pendingPacket) ReturnAnError(err error) {
	p.Reader.ReturnAnError(err)
	close(p.interrupted)
}

func (p pendingPacket) ReadMultiBuffer() (buf.MultiBuffer, error) {
	<-p.release
	return buf.MultiBuffer{buf.FromBytes([]byte{1})}, nil
}

func TestXUDPDetachDuringRead(t *testing.T) {
	testWorker(t, func(t *testing.T) {
		in, peer := pipe.New()
		defer closeTestResource(t, peer)
		p := pendingPacket{in, make(chan struct{}), make(chan struct{})}
		s := &Session{input: p, XUDP: &XUDP{}}
		if !NewSessionManager().addXUDP(s) {
			t.Fatal("registration failed")
		}
		go func() {
			mb, err := (xudpReader{s}).ReadMultiBuffer()
			defer buf.ReleaseMulti(mb)
			if err != io.EOF || !mb.IsEmpty() {
				t.Error("delivered a packet after detachment")
			}
		}()
		synctest.Wait()
		detached := make(chan struct{})
		go func() {
			s.detachXUDP()
			close(detached)
		}()
		<-p.interrupted
		select {
		case <-detached:
			t.Error("released the connection with an outstanding read")
		default:
		}
		close(p.release)
		<-detached
		if err := in.Recover(); err != nil {
			t.Fatalf("pending stop signal: %v", err)
		}
	})
}
