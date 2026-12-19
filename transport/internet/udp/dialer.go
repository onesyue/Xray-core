package udp

import (
	"context"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
	"github.com/xtls/xray-core/transport/internet/tcp/diagnostics"
)

func init() {
	common.Must(internet.RegisterTransportDialer(protocolName, dial))
}

func dial(ctx context.Context, dest net.Destination, streamSettings *internet.MemoryStreamConfig) (stat.Connection, error) {
	var conn net.Conn
	var err error
	if streamSettings != nil && streamSettings.FinalMask != nil {
		conn, err = streamSettings.FinalMask.DialUDP(ctx, dest)
	} else {
		var sockopt *internet.SocketConfig
		if streamSettings != nil {
			sockopt = streamSettings.SocketSettings
		}
		conn, err = internet.DialSystem(ctx, dest, sockopt)
	}
	counters := diagnostics.UDP(ctx)
	counters.Dial(err)
	return counters.Track(conn), err
}
