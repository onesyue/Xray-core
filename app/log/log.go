package log

import (
	"context"
	"net"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
)

// Instance is a log.Handler that handles logs.
type Instance struct {
	sync.RWMutex
	lifecycle    sync.Mutex
	handling     sync.WaitGroup
	config       *Config
	accessLogger log.Handler
	errorLogger  log.Handler
	active       bool
	dns          bool
	mask4        int
	mask6        int
}

// New creates a new log.Instance based on the given config.
func New(ctx context.Context, config *Config) (*Instance, error) {
	if config == nil {
		return nil, errors.New("日志配置为空")
	}
	m4, m6, err := ParseMaskAddress(config.MaskAddress)
	if err != nil {
		return nil, err
	}

	g := &Instance{
		config: config,
		active: false,
		dns:    config.EnableDnsLog,
		mask4:  m4,
		mask6:  m6,
	}

	// start logger now,
	// then other modules will be able to log during initialization
	if err := g.Start(); err != nil {
		return nil, err
	}

	log.RegisterHandler(g)
	errors.LogDebug(ctx, "Logger started")
	return g, nil
}

// HandlerSummary reports configured and attached handlers. It does not probe
// the underlying writers or include destinations or message contents.
type HandlerSummary struct {
	Active                      bool
	AccessEnabled, ErrorEnabled bool
	AccessReady, ErrorReady     bool
}

// HandlerSummary takes a read-only snapshot of both handlers.
func (g *Instance) HandlerSummary() HandlerSummary {
	if g == nil {
		return HandlerSummary{}
	}
	g.RLock()
	defer g.RUnlock()
	return HandlerSummary{
		Active:        g.active,
		AccessEnabled: g.config.GetAccessLogType() != LogType_None,
		ErrorEnabled:  g.config.GetErrorLogType() != LogType_None,
		AccessReady:   g.accessLogger != nil,
		ErrorReady:    g.errorLogger != nil,
	}
}

// Type implements common.HasType.
func (*Instance) Type() interface{} {
	return (*Instance)(nil)
}

// Start implements common.Runnable.Start().
func (g *Instance) Start() error {
	g.lifecycle.Lock()
	defer g.lifecycle.Unlock()
	if g.active {
		return nil
	}
	if g.config == nil {
		return errors.New("日志配置为空")
	}

	// Creator callbacks may inspect the logger. Publish the pair only when complete.
	access, err := createHandler(g.config.AccessLogType, HandlerCreatorOptions{Path: g.config.AccessLogPath})
	if err != nil {
		return errors.New("failed to initialize access logger").Base(err)
	}
	errorHandler, err := createHandler(g.config.ErrorLogType, HandlerCreatorOptions{Path: g.config.ErrorLogPath})
	if err != nil {
		common.Close(access)
		return errors.New("failed to initialize error logger").Base(err)
	}
	g.Lock()
	g.accessLogger, g.errorLogger, g.active = access, errorHandler, true
	g.Unlock()
	return nil
}

// Handle implements log.Handler.
func (g *Instance) Handle(msg log.Message) {
	handler := g.beginHandle(msg)
	if handler == nil {
		return
	}
	defer g.handling.Done()
	if g.config.MaskAddress != "" {
		msg = &MaskedMsgWrapper{Message: msg, Mask4: g.mask4, Mask6: g.mask6}
	}
	handler.Handle(msg)
}

// Reserve a handler while active, then release the lock before calling it.
func (g *Instance) beginHandle(msg log.Message) log.Handler {
	g.RLock()
	defer g.RUnlock()
	if !g.active {
		return nil
	}
	var handler log.Handler
	switch msg := msg.(type) {
	case *log.AccessMessage:
		if msg != nil {
			handler = g.accessLogger
		}
	case *log.DNSLog:
		if msg != nil && g.dns {
			handler = g.accessLogger
		}
	case *log.GeneralMessage:
		if msg != nil && msg.Severity <= g.config.ErrorLogLevel {
			handler = g.errorLogger
		}
	}
	if handler != nil {
		g.handling.Add(1)
	}
	return handler
}

func (g *Instance) Severity() log.Severity {
	return g.config.GetErrorLogLevel()
}

// Close implements common.Closable.Close().
func (g *Instance) Close() error {
	errors.LogDebug(context.Background(), "Logger closing")
	g.closeHandlers()
	return nil
}

func (g *Instance) closeHandlers() {
	g.lifecycle.Lock()
	defer g.lifecycle.Unlock()
	if !g.active {
		return
	}

	g.Lock()
	access, errorHandler := g.accessLogger, g.errorLogger
	g.accessLogger, g.errorLogger, g.active = nil, nil, false
	g.Unlock()

	g.handling.Wait()
	common.Close(access)
	common.Close(errorHandler)
}

func ParseMaskAddress(c string) (int, int, error) {
	var m4, m6 int
	switch c {
	case "half":
		m4, m6 = 16, 32
	case "quarter":
		m4, m6 = 8, 16
	case "full":
		m4, m6 = 0, 0
	case "":
		// do nothing
	default:
		if parts := strings.Split(c, "+"); len(parts) > 0 {
			if len(parts) >= 1 && parts[0] != "" {
				i, err := strconv.Atoi(strings.TrimPrefix(parts[0], "/"))
				if err != nil {
					return 32, 128, err
				}
				m4 = i
			}
			if len(parts) >= 2 && parts[1] != "" {
				i, err := strconv.Atoi(strings.TrimPrefix(parts[1], "/"))
				if err != nil {
					return 32, 128, err
				}
				m6 = i
			}
		}
	}

	if m4%8 != 0 || m4 > 32 || m4 < 0 {
		return 32, 128, errors.New("Log Mask: ipv4 mask must be divisible by 8 and between 0-32")
	}

	return m4, m6, nil
}

// MaskedMsgWrapper is to wrap the string() method to mask IP addresses in the log.
type MaskedMsgWrapper struct {
	log.Message
	Mask4 int
	Mask6 int
}

var (
	ipv4Regex = regexp.MustCompile(`(\d{1,3}\.){3}\d{1,3}`)
	ipv6Regex = regexp.MustCompile(`(?:[\da-fA-F]{0,4}:[\da-fA-F]{0,4}){2,7}`)
)

func (m *MaskedMsgWrapper) String() string {
	str := m.Message.String()

	// Process ipv4
	maskedMsg := ipv4Regex.ReplaceAllStringFunc(str, func(s string) string {
		if m.Mask4 == 32 {
			return s
		}
		if m.Mask4 == 0 {
			return "[Masked IPv4]"
		}

		parts := strings.Split(s, ".")
		for i := m.Mask4 / 8; i < 4; i++ {
			parts[i] = "*"
		}
		return strings.Join(parts, ".")
	})

	// process ipv6
	maskedMsg = ipv6Regex.ReplaceAllStringFunc(maskedMsg, func(s string) string {
		if m.Mask6 == 128 {
			return s
		}
		if m.Mask6 == 0 {
			return "Masked IPv6"
		}
		ip := net.ParseIP(s)
		if ip == nil {
			return s
		}
		return ip.Mask(net.CIDRMask(m.Mask6, 128)).String() + "/" + strconv.Itoa(m.Mask6)
	})

	return maskedMsg
}

func init() {
	common.Must(common.RegisterConfig((*Config)(nil), func(ctx context.Context, config interface{}) (interface{}, error) {
		return New(ctx, config.(*Config))
	}))
}
