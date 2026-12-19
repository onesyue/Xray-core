package httpupgrade

import "github.com/xtls/xray-core/transport/internet/tls/diagnostics"

var counters diagnostics.Counters

// SetDiagnosticsEnabled enables or pauses process-wide httpupgrade counters.
// Collection is off by default. Disabling preserves previous counts.
func SetDiagnosticsEnabled(enabled bool) { counters.SetEnabled(enabled) }

// Diagnostics returns an independent, read-only snapshot.
func Diagnostics() diagnostics.Snapshot { return counters.Snapshot() }
