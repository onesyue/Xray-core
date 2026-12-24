package mux

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
)

type rejectingDispatcher struct{ routing.Dispatcher }

func (rejectingDispatcher) Dispatch(context.Context, net.Destination) (*transport.Link, error) {
	return nil, io.ErrClosedPipe
}

func TestXUDPReleasesUnforwardedPacket(t *testing.T) {
	w := ServerWorker{dispatcher: rejectingDispatcher{}}
	meta := FrameMetadata{GlobalID: [8]byte{1}, Target: net.UDPDestination(net.DomainAddress("example.invalid"), 1)}
	for _, conflict := range []bool{false, true} {
		if conflict {
			XUDPManager.Lock()
			XUDPManager.Map[meta.GlobalID] = &XUDP{Status: Initializing}
			XUDPManager.Unlock()
		}
		b := buf.New()
		b.WriteByte(1)
		err := w.handleXUDP(context.Background(), &meta, buf.MultiBuffer{b})
		XUDPManager.Lock()
		_, found := XUDPManager.Map[meta.GlobalID]
		delete(XUDPManager.Map, meta.GlobalID)
		XUDPManager.Unlock()
		if found != conflict || (err == nil) != conflict {
			t.Fatal("unexpected conflict or dispatch result")
		}
		if b.Cap() != 0 {
			b.Release()
			t.Errorf("first packet not released on early return (conflict=%t)", conflict)
		}
	}
}

func TestXUDPSessionPublication(t *testing.T) {
	for _, closed := range []bool{false, true} {
		m := NewSessionManager()
		if closed {
			m.Close()
		}
		x := &XUDP{Status: Initializing}
		s := &Session{parent: m, XUDP: x, input: buf.NewReader(bytes.NewReader(nil)), output: buf.Discard}
		if m.addXUDP(s) == closed || x.Mux != s || x.Status != Active {
			t.Fatal("unexpected session publication")
		}
		if owner, ok := m.Get(s.ID); ok == closed || (ok && owner != s) {
			t.Fatal("session manager and packet owner disagree")
		}
		if err := s.Close(false); err != nil || m.Size() != 0 || x.Status != Expiring {
			t.Fatal("closing published session did not release ownership")
		}
	}
}
