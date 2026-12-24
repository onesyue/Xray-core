package metrics

import (
	"strings"

	"github.com/xtls/xray-core/features/stats"
)

// HandlerSnapshot reports local listener state and tag ownership without
// exposing the address, tag or counter names.
type HandlerSnapshot struct {
	StatsAvailable, Listening, Registered bool
}

// Snapshot checks the current registration without walking the counter registry.
func (p *MetricsHandler) Snapshot() HandlerSnapshot {
	if p == nil {
		return HandlerSnapshot{}
	}
	p.access.RLock()
	s := HandlerSnapshot{StatsAvailable: p.statsManager != nil, Listening: p.tcpListener != nil}
	manager, handler := p.ohm, p.handler
	p.access.RUnlock()
	if handler != nil && manager != nil {
		s.Registered = manager.GetHandler(handler.tag) == handler
	}
	return s
}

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
	manager := p.registry()
	if manager == nil {
		s.Unavailable++
		return s
	}
	manager.VisitCounters(func(name string, counter stats.Counter) bool {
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
