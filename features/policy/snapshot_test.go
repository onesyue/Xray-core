package policy

import (
	"testing"
	"time"
)

type levelManager struct {
	DefaultManager
	policy Session
}

func (m *levelManager) ForLevel(level uint32) Session {
	if level != 42 {
		panic("unexpected level")
	}
	return m.policy
}

func TestSnapshotLevel(t *testing.T) {
	for _, m := range []Manager{nil, (*levelManager)(nil), DefaultManager{}} {
		for _, level := range []uint32{0, 1} {
			got := SnapshotLevel(m, level)
			want := SessionDefault()
			if level == 1 {
				want.Timeouts.ConnectionIdle = 600 * time.Second
			}
			if got.Level != level || got.Session != want {
				t.Errorf("default level %d: %+v", level, got)
			}
		}
	}

	p := Session{
		Timeouts: Timeout{Handshake: -1, ConnectionIdle: time.Minute},
		Buffer:   Buffer{PerConnection: -2}, Stats: Stats{UserUplink: true},
	}
	m := &levelManager{policy: p}
	got := SnapshotLevel(m, 42)
	if got.Level != 42 || got.Session != p.Bounded() || m.policy != p {
		t.Fatalf("snapshot = %+v, source = %+v", got, m.policy)
	}
}
