// Package errors is a drop-in replacement for Golang lib 'errors'.
package errors // import "github.com/xtls/xray-core/common/errors"

import (
	"context"
	"reflect"
	"runtime"
	"strings"

	c "github.com/xtls/xray-core/common/ctx"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/serial"
)

const trim = len("github.com/xtls/xray-core/")

type hasInnerError interface {
	// Unwrap returns the underlying error of this one.
	Unwrap() error
}

// Error is an error object with underlying error.
type Error struct {
	prefix  []interface{}
	message []interface{}
	caller  string
	inner   error
}

// Error implements error.Error().
func (err *Error) Error() string {
	var builder strings.Builder
	var seen map[*Error]struct{}
	for err != nil {
		err.writeMessage(&builder)
		if err.inner == nil {
			break
		}
		builder.WriteString(" > ")
		next, ok := err.inner.(*Error)
		if !ok {
			builder.WriteString(err.inner.Error())
			break
		}
		// Base is mutable, so a chain can point back to a previous wrapper.
		if seen == nil {
			seen = make(map[*Error]struct{})
		}
		seen[err] = struct{}{}
		if _, repeated := seen[next]; repeated {
			builder.WriteString("[cycle]")
			break
		}
		err = next
	}
	return builder.String()
}

func (err *Error) writeMessage(builder *strings.Builder) {
	for _, prefix := range err.prefix {
		builder.WriteByte('[')
		builder.WriteString(serial.ToString(prefix))
		builder.WriteString("] ")
	}

	if len(err.caller) > 0 {
		builder.WriteString(err.caller)
		builder.WriteString(": ")
	}

	builder.WriteString(serial.Concat(err.message...))
}

// Unwrap implements hasInnerError.Unwrap()
func (err *Error) Unwrap() error {
	if err == nil {
		return nil
	}
	return err.inner
}

func (err *Error) Base(e error) *Error {
	if err == nil {
		return nil
	}
	if nilError(e) {
		e = nil
	}
	err.inner = e
	return err
}

// String returns the string representation of this error.
func (err *Error) String() string {
	return err.Error()
}

type ExportOptionHolder struct {
	SessionID uint32
}

type ExportOption func(*ExportOptionHolder)

// New returns a new error object with message formed from given arguments.
func New(msg ...interface{}) *Error {
	pc, _, _, _ := runtime.Caller(1)
	details := runtime.FuncForPC(pc).Name()
	if len(details) >= trim {
		details = details[trim:]
	}
	i := strings.Index(details, ".")
	if i > 0 {
		details = details[:i]
	}
	return &Error{
		message: msg,
		caller:  details,
	}
}

func LogDebug(ctx context.Context, msg ...interface{}) {
	doLog(ctx, nil, log.Severity_Debug, msg...)
}

func LogDebugInner(ctx context.Context, inner error, msg ...interface{}) {
	doLog(ctx, inner, log.Severity_Debug, msg...)
}

func LogInfo(ctx context.Context, msg ...interface{}) {
	doLog(ctx, nil, log.Severity_Info, msg...)
}

func LogInfoInner(ctx context.Context, inner error, msg ...interface{}) {
	doLog(ctx, inner, log.Severity_Info, msg...)
}

func LogWarning(ctx context.Context, msg ...interface{}) {
	doLog(ctx, nil, log.Severity_Warning, msg...)
}

func LogWarningInner(ctx context.Context, inner error, msg ...interface{}) {
	doLog(ctx, inner, log.Severity_Warning, msg...)
}

func LogError(ctx context.Context, msg ...interface{}) {
	doLog(ctx, nil, log.Severity_Error, msg...)
}

func LogErrorInner(ctx context.Context, inner error, msg ...interface{}) {
	doLog(ctx, inner, log.Severity_Error, msg...)
}

func doLog(ctx context.Context, inner error, severity log.Severity, msg ...interface{}) {
	handler := log.HandlerForSeverity(severity)
	if handler == nil {
		return
	}
	pc, _, _, _ := runtime.Caller(2)
	details := runtime.FuncForPC(pc).Name()
	if len(details) >= trim {
		details = details[trim:]
	}
	i := strings.Index(details, ".")
	if i > 0 {
		details = details[:i]
	}
	err := &Error{
		message: msg,
		caller:  details,
	}
	err.Base(inner)
	if ctx != nil && ctx != context.Background() {
		id := uint32(c.IDFromContext(ctx))
		if id > 0 {
			err.prefix = append(err.prefix, id)
		}
	}
	handler.Handle(&log.GeneralMessage{
		Severity: severity,
		Content:  err,
	})
}

func nilError(err error) bool {
	v := reflect.ValueOf(err)
	return err == nil || v.Kind() == reflect.Pointer && v.IsNil()
}

// Cause follows single-error wrappers and stops at a repeated wrapper in a cycle.
// For wrappers that cannot be tracked by equality, limit traversal to 1024 of
// those wrappers. Ordinary comparable chains have no depth limit.
func Cause(err error) error {
	if nilError(err) {
		return nil
	}
	seen := make(map[error]struct{})
	untracked := 0
	for {
		wrapper, ok := err.(hasInnerError)
		if !ok {
			return err
		}
		// Even comparable values containing NaN cannot be found again in a map.
		if reflect.ValueOf(err).Comparable() && err == err {
			if _, repeated := seen[err]; repeated {
				return err
			}
			seen[err] = struct{}{}
		} else {
			if untracked == 1024 {
				return err
			}
			untracked++
		}
		next := wrapper.Unwrap()
		if nilError(next) {
			return err
		}
		err = next
	}
}
