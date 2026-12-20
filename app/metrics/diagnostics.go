package metrics

import (
	"strings"

	"github.com/xtls/xray-core/features/stats"
)

// RegistrySnapshot counts registry entries without reading counter values or
// retaining names. Unavailable indicates that there is no stats manager.
type RegistrySnapshot struct {
	Recognized, Other, Malformed, Missing, Unavailable int
}

// DiagnosticSnapshot inspects counter metadata only when explicitly enabled.
func (p *MetricsHandler) DiagnosticSnapshot(enabled bool) (s RegistrySnapshot) {
	if !enabled {
		return s
	}
	if p == nil || p.statsManager == nil {
		s.Unavailable++
		return s
	}
	p.statsManager.VisitCounters(func(name string, counter stats.Counter) bool {
		parts := strings.SplitN(name, ">>>", 5)
		switch {
		case counter == nil:
			s.Missing++
		case len(parts) != 4 || parts[0] == "" || parts[1] == "" || parts[2] == "" || parts[3] == "":
			s.Malformed++
		case parts[0] == "inbound" || parts[0] == "outbound" || parts[0] == "user":
			s.Recognized++
		default:
			s.Other++
		}
		return true
	})
	return s
}
