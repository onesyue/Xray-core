package policy

import (
	"time"

	"github.com/xtls/xray-core/features/policy"
)

// Duration converts Second to time.Duration.
func (s *Second) Duration() time.Duration {
	if s == nil {
		return 0
	}
	return time.Second * time.Duration(s.Value)
}

// ToCorePolicy applies only explicit limits, including zero, to the defaults.
func (p *Policy) ToCorePolicy() policy.Session {
	cp := policy.SessionDefault()
	if timeout := p.GetTimeout(); timeout != nil {
		if timeout.Handshake != nil {
			cp.Timeouts.Handshake = timeout.Handshake.Duration()
		}
		if timeout.ConnectionIdle != nil {
			cp.Timeouts.ConnectionIdle = timeout.ConnectionIdle.Duration()
		}
		if timeout.UplinkOnly != nil {
			cp.Timeouts.UplinkOnly = timeout.UplinkOnly.Duration()
		}
		if timeout.DownlinkOnly != nil {
			cp.Timeouts.DownlinkOnly = timeout.DownlinkOnly.Duration()
		}
	}
	if stats := p.GetStats(); stats != nil {
		cp.Stats.UserUplink = stats.UserUplink
		cp.Stats.UserDownlink = stats.UserDownlink
		cp.Stats.UserOnline = stats.UserOnline
	}
	if buffer := p.GetBuffer(); buffer != nil {
		cp.Buffer.PerConnection = buffer.Connection
	}
	return cp.Bounded()
}

// ToCorePolicy converts this SystemPolicy to policy.System.
func (p *SystemPolicy) ToCorePolicy() policy.System {
	stats := p.GetStats()
	return policy.System{
		Stats: policy.SystemStats{
			InboundUplink:    stats.GetInboundUplink(),
			InboundDownlink:  stats.GetInboundDownlink(),
			OutboundUplink:   stats.GetOutboundUplink(),
			OutboundDownlink: stats.GetOutboundDownlink(),
		},
	}
}
