package log // import "github.com/xtls/xray-core/common/log"

import (
	"sync/atomic"

	"github.com/xtls/xray-core/common/serial"
)

// Message is the interface for all log messages.
type Message interface {
	String() string
}

// Handler is the interface for log handler.
type Handler interface {
	Handle(msg Message)
}

// GeneralMessage is a general log message that can contain all kind of content.
type GeneralMessage struct {
	Severity Severity
	Content  interface{}
}

// String implements Message.
func (m *GeneralMessage) String() string {
	return "[" + m.Severity.String() + "] " + serial.ToString(m.Content)
}

// Record writes a message into log stream.
func Record(msg Message) {
	if h := logHandler.Load(); h != nil {
		(*h).Handle(msg)
	}
}

type SeverityLogger interface {
	Handler
	Severity() Severity
}

func handlerAndSeverity() (Handler, Severity) {
	h := logHandler.Load()
	if h == nil {
		return nil, Severity_Debug
	}
	if sh, ok := (*h).(SeverityLogger); ok {
		return *h, sh.Severity()
	}
	// log everything by default
	return *h, Severity_Debug
}

func GetSeverity() Severity {
	_, severity := handlerAndSeverity()
	return severity
}

// HandlerForSeverity returns the current handler if it accepts severity.
// Use the returned handler for this message even if registration changes.
func HandlerForSeverity(severity Severity) Handler {
	h, level := handlerAndSeverity()
	if level < severity {
		return nil
	}
	return h
}

var logHandler atomic.Pointer[Handler]

// RegisterHandler registers a new handler as current log handler. Previous registered handler will be discarded.
func RegisterHandler(handler Handler) {
	if handler == nil {
		panic("Log handler is nil")
	}
	logHandler.Store(&handler)
}
