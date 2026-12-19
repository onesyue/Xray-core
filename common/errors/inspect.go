package errors

import (
	"context"
	"io"

	"github.com/xtls/xray-core/common/log"
)

// Inspect suggests a severity and category from the root cause without
// formatting or logging the error. A nil error yields Severity_Unknown and "".
// For combined or joined errors the most severe cause wins, first on ties.
func Inspect(err error) (severity log.Severity, category string) {
	cause := Cause(err)
	switch cause {
	case nil:
		return log.Severity_Unknown, ""
	case io.EOF:
		return log.Severity_Debug, "eof"
	case context.Canceled:
		return log.Severity_Info, "canceled"
	case context.DeadlineExceeded:
		return log.Severity_Warning, "timeout"
	}

	switch e := cause.(type) {
	case multiError:
		return inspectMany(e)
	case interface{ Unwrap() []error }:
		return inspectMany(e.Unwrap())
	case interface{ Timeout() bool }:
		if e.Timeout() {
			return log.Severity_Warning, "timeout"
		}
	}
	return log.Severity_Error, "other"
}

func inspectMany(errs []error) (severity log.Severity, category string) {
	for _, err := range errs {
		s, c := Inspect(err)
		// Lower non-zero values are more severe.
		if s != log.Severity_Unknown && (severity == log.Severity_Unknown || s < severity) {
			severity, category = s, c
		}
	}
	return severity, category
}
