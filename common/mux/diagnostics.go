package mux

import "sync/atomic"

// SessionSnapshot is a single view of a session manager. Count has the
// same rollover semantics as SessionManager.Count.
type SessionSnapshot struct {
	Active int
	Count  int
	Closed bool
}

// Snapshot reads the session state under a single read lock.
func (m *SessionManager) Snapshot() SessionSnapshot {
	m.RLock()
	defer m.RUnlock()
	return SessionSnapshot{Active: len(m.sessions), Count: int(m.count), Closed: m.closed}
}

// SessionSnapshot returns the state of the client's session manager.
func (m *ClientWorker) SessionSnapshot() SessionSnapshot { return m.sessionManager.Snapshot() }

// SessionSnapshot returns the state of the server's session manager.
func (w *ServerWorker) SessionSnapshot() SessionSnapshot { return w.sessionManager.Snapshot() }

// Diagnostics contains process-wide frame anomalies, without peer or session identifiers.
type Diagnostics struct {
	InvalidMetadata  uint64
	UnknownStatus    uint64
	TruncatedFrames  uint64
	OversizedPackets uint64
	MissingSessions  uint64 // data continuations for an unknown session
}

var diagnostics struct {
	invalidMetadata, unknownStatus, truncatedFrames, oversizedPackets, missingSessions atomic.Uint64
}

// SnapshotDiagnostics returns a detached copy. Each counter is read independently.
func SnapshotDiagnostics() Diagnostics {
	return Diagnostics{
		InvalidMetadata:  diagnostics.invalidMetadata.Load(),
		UnknownStatus:    diagnostics.unknownStatus.Load(),
		TruncatedFrames:  diagnostics.truncatedFrames.Load(),
		OversizedPackets: diagnostics.oversizedPackets.Load(),
		MissingSessions:  diagnostics.missingSessions.Load(),
	}
}
