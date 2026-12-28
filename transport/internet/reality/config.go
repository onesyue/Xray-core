package reality

import (
	"context"
	"io"
	"net"
	"os"
	"sync/atomic"
	"time"

	"github.com/cloudflare/circl/sign/mldsa/mldsa65"
	"github.com/xtls/reality"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/transport/internet"
)

const (
	defaultREALITYDialTimeout      = 10 * time.Second
	defaultREALITYProbeDialTimeout = 5 * time.Second
)

// DialContextFunc dials a REALITY camouflage destination.
type DialContextFunc func(ctx context.Context, network, addr string) (net.Conn, error)

var (
	customDialContext  atomic.Pointer[DialContextFunc]
	defaultREALITYDial = net.Dialer{Timeout: defaultREALITYDialTimeout}
)

func init() {
	reality.SetProbeDialForTest(realityProbeDial)
}

func realityProbeDial(network, addr string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), defaultREALITYProbeDialTimeout)
	defer cancel()
	return realityDialContext(ctx, network, addr)
}

// RegisterDialContext installs an optional process-wide dialer for REALITY
// camouflage handshakes. Passing nil restores the default net.Dialer.DialContext.
func RegisterDialContext(fn DialContextFunc) {
	if fn == nil {
		customDialContext.Store(nil)
		return
	}
	hook := fn
	customDialContext.Store(&hook)
}

func realityDialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	if fn := customDialContext.Load(); fn != nil && *fn != nil {
		return (*fn)(ctx, network, addr)
	}
	return defaultREALITYDial.DialContext(ctx, network, addr)
}

func (c *Config) GetREALITYConfig() *reality.Config {
	config := &reality.Config{
		DialContext: realityDialContext,

		Show: c.Show,
		Type: c.Type,
		Dest: c.Dest,
		Xver: byte(c.Xver),

		PrivateKey:   c.PrivateKey,
		MinClientVer: c.MinClientVer,
		MaxClientVer: c.MaxClientVer,
		MaxTimeDiff:  time.Duration(c.MaxTimeDiff) * time.Millisecond,

		NextProtos:                  nil, // should be nil
		SessionTicketsDisabled:      true,
		DynamicRecordSizingDisabled: true,

		KeyLogWriter: KeyLogWriterFromConfig(c),
	}
	if c.Mldsa65Seed != nil {
		_, key := mldsa65.NewKeyFromSeed((*[32]byte)(c.Mldsa65Seed))
		config.Mldsa65Key = key.Bytes()
	}
	if c.LimitFallbackUpload != nil {
		config.LimitFallbackUpload.AfterBytes = c.LimitFallbackUpload.AfterBytes
		config.LimitFallbackUpload.BytesPerSec = c.LimitFallbackUpload.BytesPerSec
		config.LimitFallbackUpload.BurstBytesPerSec = c.LimitFallbackUpload.BurstBytesPerSec
	}
	if c.LimitFallbackDownload != nil {
		config.LimitFallbackDownload.AfterBytes = c.LimitFallbackDownload.AfterBytes
		config.LimitFallbackDownload.BytesPerSec = c.LimitFallbackDownload.BytesPerSec
		config.LimitFallbackDownload.BurstBytesPerSec = c.LimitFallbackDownload.BurstBytesPerSec
	}
	config.ServerNames = make(map[string]bool)
	for _, serverName := range c.ServerNames {
		config.ServerNames[serverName] = true
	}
	config.ShortIds = make(map[[8]byte]bool)
	for _, shortId := range c.ShortIds {
		config.ShortIds[*(*[8]byte)(shortId)] = true
	}
	return config
}

func KeyLogWriterFromConfig(c *Config) io.Writer {
	if len(c.MasterKeyLog) <= 0 || c.MasterKeyLog == "none" {
		return nil
	}

	writer, err := os.OpenFile(c.MasterKeyLog, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		errors.LogErrorInner(context.Background(), err, "failed to open ", c.MasterKeyLog, " as master key log")
	}

	return writer
}

func ConfigFromStreamSettings(settings *internet.MemoryStreamConfig) *Config {
	if settings == nil {
		return nil
	}
	config, ok := settings.SecuritySettings.(*Config)
	if !ok {
		return nil
	}
	return config
}
