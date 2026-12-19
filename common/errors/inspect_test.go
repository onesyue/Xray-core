package errors_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"

	xerrors "github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
)

type timeoutError bool

func (timeoutError) Error() string   { panic("Inspect formatted the error") }
func (e timeoutError) Timeout() bool { return bool(e) }

func TestInspect(t *testing.T) {
	shared := xerrors.New("read").Base(fmt.Errorf("stream: %w", io.EOF))
	for _, tt := range []struct {
		name     string
		err      error
		severity log.Severity
		category string
	}{
		{"nil", nil, log.Severity_Unknown, ""},
		{"typed nil", (*xerrors.Error)(nil), log.Severity_Unknown, ""},
		{"wrapped EOF", shared, log.Severity_Debug, "eof"},
		{"canceled", xerrors.New("cancel").Base(context.Canceled), log.Severity_Info, "canceled"},
		{"deadline", context.DeadlineExceeded, log.Severity_Warning, "timeout"},
		{"timeout", timeoutError(true), log.Severity_Warning, "timeout"},
		{"other", timeoutError(false), log.Severity_Error, "other"},
		{"message is not a cause", xerrors.New("EOF"), log.Severity_Error, "other"},
		{"combined", xerrors.Combine(shared, context.Canceled), log.Severity_Info, "canceled"},
		{"joined", errors.Join(io.ErrUnexpectedEOF, shared), log.Severity_Error, "other"},
		{"nested", xerrors.New("outer").Base(errors.Join(shared, xerrors.Combine(context.DeadlineExceeded, (*xerrors.Error)(nil)))), log.Severity_Warning, "timeout"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			severity, category := xerrors.Inspect(tt.err)
			if severity != tt.severity || category != tt.category {
				t.Fatalf("Inspect = (%v, %q), want (%v, %q)", severity, category, tt.severity, tt.category)
			}
			if xerrors.Cause(shared) != io.EOF {
				t.Fatal("inspection changed the shared chain")
			}
		})
	}
}
