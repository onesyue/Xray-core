package buf

import "sync/atomic"

// Diagnostics counts process-wide buffer events. A short write can be retried
// and is not itself a truncation.
type Diagnostics struct {
	Truncations   uint64 // SplitFirstBytes discarded a packet suffix
	WritePressure uint64 // Write or WriteByte returned ErrBufferFull
	ReadPressure  uint64 // ReadFullFrom requested more than the available space
}

var diagnostics struct {
	truncations, writePressure, readPressure atomic.Uint64
}

// SnapshotDiagnostics returns a detached copy. Each counter is read independently.
func SnapshotDiagnostics() Diagnostics {
	return Diagnostics{
		Truncations:   diagnostics.truncations.Load(),
		WritePressure: diagnostics.writePressure.Load(),
		ReadPressure:  diagnostics.readPressure.Load(),
	}
}
