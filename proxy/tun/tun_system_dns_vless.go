//go:build yue_profile_vless && ((linux && !android) || freebsd)

package tun

import (
	"context"

	"github.com/xtls/xray-core/common/errors"
)

// verifyDNSRouting is the VLESS-profile stand-in for tun_system_dns.go.
//
// Upstream v26.10.21's system-DNS probe imports app/dns. That package's DoQ
// name server imports github.com/apernet/quic-go, and scripts/check-profile-deps.sh
// rejects both in the VLESS role. WireGuard still links this package for its
// netstack, so the probe has to compile, but the VLESS role does not register
// a TUN inbound and must not take over the host resolver. Fail closed.
//
// This file is not in the signed fork tag. go mod vendor deletes it and
// restores the unsplit probe; put the split back before shipping.
var verifyDNSRouting = func(context.Context, string, string, string) error {
	return errors.New("system DNS takeover is not available in the yue_profile_vless build")
}
