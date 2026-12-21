package log_test

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/net"
)

type testLogger struct {
	value string
}

func (l *testLogger) Handle(msg log.Message) {
	l.value = msg.String()
}

func TestLogRecord(t *testing.T) {
	previous := log.HandlerForSeverity(log.Severity_Unknown)
	t.Cleanup(func() { log.RegisterHandler(previous) })
	var logger testLogger
	log.RegisterHandler(&logger)

	ip := "8.8.8.8"
	log.Record(&log.GeneralMessage{
		Severity: log.Severity_Error,
		Content:  net.ParseAddress(ip),
	})

	if diff := cmp.Diff("[Error] "+ip, logger.value); diff != "" {
		t.Error(diff)
	}
}

type concurrentHandler log.Severity

func (h concurrentHandler) Severity() log.Severity { return log.Severity(h) }

func (concurrentHandler) Handle(msg log.Message) {
	msg.(*log.GeneralMessage).Content.(*atomic.Int32).Add(1)
}

func TestConcurrentHandlerSwap(t *testing.T) {
	previous := log.HandlerForSeverity(log.Severity_Unknown)
	t.Cleanup(func() { log.RegisterHandler(previous) })

	var wg sync.WaitGroup
	for _, level := range []log.Severity{log.Severity_Debug, log.Severity_Error} {
		wg.Go(func() {
			for range 1000 {
				log.RegisterHandler(concurrentHandler(level))
				if got := log.GetSeverity(); got != log.Severity_Debug && got != log.Severity_Error {
					t.Errorf("unexpected severity %v", got)
					return
				}
				if h := log.HandlerForSeverity(log.Severity_Debug); h != nil && h != concurrentHandler(log.Severity_Debug) {
					t.Errorf("unexpected debug handler %v", h)
					return
				}
				var calls atomic.Int32
				log.Record(&log.GeneralMessage{Severity: log.Severity_Error, Content: &calls})
				if got := calls.Load(); got != 1 {
					t.Errorf("message handled %d times, want 1", got)
					return
				}
			}
		})
	}
	wg.Wait()
}
