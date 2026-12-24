//go:build !linux

package internet

import "github.com/xtls/xray-core/common/net"

// SetTCPQuickAck is a no-op on non-Linux platforms.
func SetTCPQuickAck(net.Conn) {}
