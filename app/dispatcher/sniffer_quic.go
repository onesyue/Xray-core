//go:build !yue_profile_vless

package dispatcher

import (
	"context"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol/quic"
)

const vlessProfile = false

func roleProtocolSniffers() []protocolSnifferWithMetadata {
	return []protocolSnifferWithMetadata{
		{sniffQUIC, false, net.Network_UDP},
	}
}

func sniffQUIC(_ context.Context, payload []byte) (SniffResult, error) {
	var result SniffResult
	var err error
	switch {
	case len(payload) == 0:
		err = common.ErrNoClue
	case len(payload) < 8 || payload[0]&0xc0 != 0xc0:
		// Even a non-Initial long header needs flags, version, two ID
		// lengths and a payload length. Avoid allocating parser scratch.
		err = errUnknownContent
	default:
		result, err = quic.SniffQUIC(payload)
	}
	if c := diagnostics.Load(); c != nil {
		c.quic.record(err)
	}
	if err != nil {
		return nil, err
	}
	return result, nil
}
