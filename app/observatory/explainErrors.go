package observatory

import (
	"sync/atomic"

	"github.com/xtls/xray-core/common/errors"
)

type errorCollector struct {
	latest atomic.Pointer[errors.Error]
}

func (e *errorCollector) SubmitError(err error) {
	// Feedback can arrive after the request has returned. Never mutate an
	// error that the logging goroutine may already be formatting.
	e.latest.Store(errors.New("underlying connection error").Base(err))
}

func newErrorCollector() *errorCollector {
	return &errorCollector{}
}

func (e *errorCollector) UnderlyingError() error {
	if err := e.latest.Load(); err != nil {
		return err
	}
	return errors.New("failed to produce report")
}
