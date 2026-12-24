package mux

import (
	"bytes"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/transport"
)

func TestMissingSessionDiagnostics(t *testing.T) {
	want := SnapshotDiagnostics()
	sm := NewSessionManager()
	link := transport.Link{Writer: buf.Discard}
	client := ClientWorker{sessionManager: sm, link: link}
	server := ServerWorker{sessionManager: sm, link: &link}
	frame := &FrameMetadata{SessionStatus: SessionStatusKeep, Option: OptionData}
	for _, handle := range []func(*FrameMetadata, *buf.BufferedReader) error{
		client.handleStatusKeep, server.handleStatusKeep,
	} {
		reader := &buf.BufferedReader{Reader: buf.NewReader(bytes.NewReader([]byte{0, 1, 2}))}
		if err := handle(frame, reader); err != nil || reader.BufferedBytes() != 0 {
			t.Fatal("unknown session data not discarded")
		}
		want.MissingSessions++
	}
	if SnapshotDiagnostics() != want {
		t.Fatal("missing sessions not counted")
	}
	if !sm.CloseIfNoSessionAndIdle(0, 0) || client.SessionSnapshot() != (SessionSnapshot{Closed: true}) || server.SessionSnapshot() != client.SessionSnapshot() {
		t.Fatal("workers did not observe closure")
	}
}

func TestConcurrentSessionSnapshots(t *testing.T) {
	m := NewSessionManager()
	want := SnapshotDiagnostics()
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			s := m.Allocate(&ClientStrategy{}, nil, nil)
			snap := m.Snapshot()
			if snap.Closed || snap.Active < 1 || snap.Active > snap.Count {
				t.Error("inconsistent session state")
			}
			m.Remove(false, s.ID)
			var f FrameMetadata
			_ = f.UnmarshalFromBuffer(buf.FromBytes([]byte{0, 0, 0xff, 0}), false)
			_ = SnapshotDiagnostics()
		})
	}
	wg.Wait()
	want.UnknownStatus += 16
	if m.Snapshot() != (SessionSnapshot{Count: 16}) || SnapshotDiagnostics() != want {
		t.Fatal("lost concurrent session or frame updates")
	}
}
