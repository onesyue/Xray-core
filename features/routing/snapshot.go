package routing

import (
	"reflect"

	"github.com/xtls/xray-core/common/net"
)

// ContextSnapshot describes the available routing metadata without exposing
// addresses, ports, tags, user identities, protocols, or attribute contents.
type ContextSnapshot struct {
	Network         net.Network
	HasInboundTag   bool
	HasTargetDomain bool
	HasProtocol     bool
	HasUser         bool
	AttributeCount  int
	SkipDNSResolve  bool
}

// SnapshotContext reads metadata from a stable context. It deliberately avoids
// GetTargetIPs, which may resolve a domain and populate a DNS cache.
func SnapshotContext(ctx Context) ContextSnapshot {
	if v := reflect.ValueOf(ctx); ctx == nil || v.Kind() == reflect.Pointer && v.IsNil() {
		return ContextSnapshot{}
	}
	if provider, ok := ctx.(interface{ SnapshotContext() ContextSnapshot }); ok {
		return provider.SnapshotContext()
	}
	return ContextSnapshot{
		Network:         ctx.GetNetwork(),
		HasInboundTag:   ctx.GetInboundTag() != "",
		HasTargetDomain: ctx.GetTargetDomain() != "",
		HasProtocol:     ctx.GetProtocol() != "",
		HasUser:         ctx.GetUser() != "",
		AttributeCount:  len(ctx.GetAttributes()),
		SkipDNSResolve:  ctx.GetSkipDNSResolve(),
	}
}
