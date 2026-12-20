package observatory

// ProbeSnapshot counts the latest outcome per outbound, without identifiers.
type ProbeSnapshot struct {
	Alive, Failed, Unknown int
}

// DiagnosticSnapshot classifies a regular or burst observation only on request.
// Missing results and burst windows with no samples are unknown, not failures.
func (r *ObservationResult) DiagnosticSnapshot(enabled bool) (s ProbeSnapshot) {
	if !enabled {
		return s
	}
	for _, status := range r.GetStatus() {
		switch {
		case status == nil || (status.HealthPing != nil && status.HealthPing.All <= 0):
			s.Unknown++
		case status.Alive:
			s.Alive++
		case status.HealthPing == nil && status.LastTryTime == 0 && status.LastErrorReason == "":
			s.Unknown++
		default:
			s.Failed++
		}
	}
	return s
}
