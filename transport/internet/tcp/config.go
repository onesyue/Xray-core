package tcp

import (
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/transport/internet"
)

func init() {
	common.Must(internet.RegisterProtocolConfigCreator(protocolName, func() interface{} {
		return new(Config)
	}))
}

// Validate the header before opening a socket or starting listener background work.
func parseTCPSettings(settings *internet.MemoryStreamConfig) (*Config, internet.ConnectionAuthenticator, error) {
	if settings == nil {
		return nil, nil, errors.New("missing TCP stream settings")
	}
	config, ok := settings.ProtocolSettings.(*Config)
	if !ok || config == nil {
		return nil, nil, errors.New("invalid TCP settings")
	}
	if config.HeaderSettings == nil {
		return config, nil, nil
	}
	header, err := config.HeaderSettings.GetInstance()
	if err != nil {
		return nil, nil, errors.New("invalid header settings").Base(err)
	}
	auth, err := internet.CreateConnectionAuthenticator(header)
	if err != nil {
		return nil, nil, errors.New("failed to create header authenticator").Base(err)
	}
	return config, auth, nil
}
