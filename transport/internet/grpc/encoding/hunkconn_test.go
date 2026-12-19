package encoding

import (
	"bytes"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"google.golang.org/grpc"
)

type fakeStream[T any] struct {
	grpc.ClientStream
	frames []*T
	closes atomic.Int32
}

func (s *fakeStream[T]) Recv() (*T, error) {
	if len(s.frames) == 0 {
		return nil, io.EOF
	}
	frame := s.frames[0]
	s.frames = s.frames[1:]
	return frame, nil
}

func (*fakeStream[T]) Send(*T) error      { return nil }
func (s *fakeStream[T]) CloseSend() error { s.closes.Add(1); return nil }

func TestHunkReadRemainder(t *testing.T) {
	data := bytes.Repeat([]byte("ab"), buf.Size)
	r := NewHunkReadWriter(&fakeStream[Hunk]{frames: []*Hunk{{Data: data}}}, nil)
	var head [1]byte
	if n, err := r.Read(head[:]); n != 1 || err != nil {
		t.Fatal("missing prefix")
	}
	mb, err := r.ReadMultiBuffer()
	defer buf.ReleaseMulti(mb)
	if err != nil || len(mb) != 1 || !bytes.Equal(mb[0].Bytes(), data[1:]) {
		t.Fatal("partial read repeated consumed bytes")
	}
}

func TestSkipEmptyHunks(t *testing.T) {
	r := NewHunkReadWriter(&fakeStream[Hunk]{frames: []*Hunk{{}, {Data: []byte("x")}}}, nil)
	if n, err := r.Read(nil); n != 0 || err != nil {
		t.Fatal("zero length read")
	}
	var b [1]byte
	if n, err := r.Read(b[:]); n != 1 || err != nil || b[0] != 'x' {
		t.Error("empty frame interrupted read")
	}
	m := NewMultiHunkReadWriter(&fakeStream[MultiHunk]{frames: []*MultiHunk{{Data: [][]byte{nil}}, {Data: [][]byte{[]byte("x")}}}}, nil)
	mb, err := m.ReadMultiBuffer()
	defer buf.ReleaseMulti(mb)
	if err != nil || mb.Len() != 1 {
		t.Error("empty multi frame interrupted read")
	}
}

func TestStreamCloseOnce(t *testing.T) {
	s, m := new(fakeStream[Hunk]), new(fakeStream[MultiHunk])
	var canceled atomic.Int32
	cancel := func() { canceled.Add(1) }
	r, mr := NewHunkReadWriter(s, cancel), NewMultiHunkReadWriter(m, cancel)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { r.Close(); mr.Close() })
	}
	wg.Wait()
	if s.closes.Load() != 1 || m.closes.Load() != 1 || canceled.Load() != 2 {
		t.Error("duplicate shutdown")
	}
	if _, err := r.Write(nil); err != io.ErrClosedPipe {
		t.Error("write after close")
	}
	if err := mr.WriteMultiBuffer(nil); err != io.ErrClosedPipe {
		t.Error("multi write after close")
	}
	if _, err := r.ReadMultiBuffer(); err != io.EOF {
		t.Error("read after close")
	}
	if _, err := mr.ReadMultiBuffer(); err != io.EOF {
		t.Error("multi read after close")
	}
}

type blockedStream struct {
	fakeStream[Hunk]
	started  chan struct{}
	canceled chan struct{}
	finished chan struct{}
}

func (s *blockedStream) Send(*Hunk) error {
	close(s.started)
	<-s.canceled
	close(s.finished)
	return io.ErrClosedPipe
}
func (s *blockedStream) CloseSend() error {
	select {
	case <-s.finished:
		return nil
	default:
		return io.ErrClosedPipe
	}
}
func TestCloseInterruptsSend(t *testing.T) {
	s := &blockedStream{started: make(chan struct{}), canceled: make(chan struct{}), finished: make(chan struct{})}
	r := NewHunkReadWriter(s, func() { close(s.canceled) })
	done := make(chan struct{})
	go func() { defer close(done); r.Write([]byte("x")) }()
	<-s.started
	if err := r.Close(); err != nil {
		t.Fatal("CloseSend overlapped Send")
	}
	<-done
}
