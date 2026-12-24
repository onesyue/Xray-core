package reality

import (
	"net"
	"strings"
	"sync/atomic"

	"github.com/xtls/reality"
	"github.com/xtls/xray-core/common/errors"
)

// HandshakeStats covers Server/ServerContext and UClient in this package.
// The two server rejection counts are subsets of ServerFailures. A client
// fallback is a completed TLS handshake without REALITY verification.
type HandshakeStats struct {
	ServerFailures       uint64
	ServerNameRejections uint64
	AuthRejections       uint64
	ClientFailures       uint64
	ClientFallbacks      uint64
}

var handshakes struct {
	serverFailures, serverNameRejections, authRejections atomic.Uint64
	clientFailures, clientFallbacks                      atomic.Uint64
}

// ReadHandshakeStats returns process totals. Fields are read independently.
// No peer addresses, names, identifiers or error strings are retained.
func ReadHandshakeStats() HandshakeStats {
	return HandshakeStats{
		ServerFailures:       handshakes.serverFailures.Load(),
		ServerNameRejections: handshakes.serverNameRejections.Load(),
		AuthRejections:       handshakes.authRejections.Load(),
		ClientFailures:       handshakes.clientFailures.Load(),
		ClientFallbacks:      handshakes.clientFallbacks.Load(),
	}
}

func recordServerFailure(peer net.Addr, err error) {
	handshakes.serverFailures.Add(1)
	// The pinned server returns untyped errors. Match its complete envelope
	// before inspecting the reason: dial/read errors and names can contain
	// arbitrary text. Unknown formats only contribute to the total.
	msg, ok := strings.CutPrefix(err.Error(), "REALITY: processed invalid connection from ")
	if !ok || peer == nil {
		return
	}
	reason, ok := strings.CutPrefix(msg, peer.String()+": ")
	if !ok {
		return
	}
	switch {
	case strings.HasPrefix(reason, "server name mismatch: "):
		handshakes.serverNameRejections.Add(1)
	case reason == "authentication failed or validation criteria not met":
		// The server folds short ID, time, version and replay checks into
		// this same reason. Never attribute it to a specific check.
		handshakes.authRejections.Add(1)
	}
}

func recordClientHandshake(err error, verified bool) {
	if err != nil {
		handshakes.clientFailures.Add(1)
	} else if !verified {
		handshakes.clientFallbacks.Add(1)
	}
}

// ConfigValidator is an optional local diagnostic for known client settings.
// Its counters are independent of live handshakes. The zero value is ready
// for use. It does not authenticate peers or participate in the handshake.
type ConfigValidator struct {
	serverNameRejections atomic.Uint64
	shortIDRejections    atomic.Uint64
}

// ValidatorStats counts the first mismatched setting per local check.
type ValidatorStats struct {
	ServerNameRejections uint64
	ShortIDRejections    uint64
}

// Check compares the effective name and eight-byte short ID against an
// immutable server configuration, in server validation order.
func (v *ConfigValidator) Check(server *reality.Config, name string, shortID [8]byte) error {
	if server == nil {
		return errors.New("缺少 REALITY 服务端配置")
	}
	if !server.ServerNames[name] {
		v.serverNameRejections.Add(1)
		return errors.New("REALITY 服务器名称不匹配")
	}
	if !server.ShortIds[shortID] {
		v.shortIDRejections.Add(1)
		return errors.New("REALITY 短 ID 不匹配")
	}
	return nil
}

// Stats returns a copy of the local counts, reading each field independently.
func (v *ConfigValidator) Stats() ValidatorStats {
	return ValidatorStats{
		ServerNameRejections: v.serverNameRejections.Load(),
		ShortIDRejections:    v.shortIDRejections.Load(),
	}
}
