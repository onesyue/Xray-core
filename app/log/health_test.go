package log

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"

	clog "github.com/xtls/xray-core/common/log"
)

type probeHandler struct {
	messages, closes int
	onHandle         func()
	onClose          func()
}

func (h *probeHandler) Handle(clog.Message) {
	h.messages++
	if h.onHandle != nil {
		h.onHandle()
	}
}

func (h *probeHandler) Close() error {
	h.closes++
	if h.onClose != nil {
		h.onClose()
	}
	return nil
}

func syntheticCreator(t *testing.T, typ LogType, creator HandlerCreator) {
	t.Helper()
	handlerCreatorMapLock.RLock()
	old, exists := handlerCreatorMap[typ]
	handlerCreatorMapLock.RUnlock()
	t.Cleanup(func() {
		handlerCreatorMapLock.Lock()
		defer handlerCreatorMapLock.Unlock()
		if exists {
			handlerCreatorMap[typ] = old
		} else {
			delete(handlerCreatorMap, typ)
		}
	})
	if err := RegisterHandlerCreator(typ, creator); err != nil {
		t.Fatal(err)
	}
}

func TestCreatorCanRegister(t *testing.T) {
	const typ LogType = 200
	h := new(probeHandler)
	syntheticCreator(t, typ, func(LogType, HandlerCreatorOptions) (clog.Handler, error) {
		if !handlerCreatorMapLock.TryLock() {
			return nil, errors.New("registry locked during callback")
		}
		handlerCreatorMapLock.Unlock()
		return nil, RegisterHandlerCreator(typ, func(LogType, HandlerCreatorOptions) (clog.Handler, error) {
			return h, nil
		})
	})
	if _, err := createHandler(typ, HandlerCreatorOptions{}); err != nil {
		t.Fatal(err)
	}
	if got, err := createHandler(typ, HandlerCreatorOptions{}); err != nil || got != h {
		t.Fatal("creator did not take effect")
	}
}

func TestLoggerStartRetry(t *testing.T) {
	const access, failure LogType = 201, 202
	h := new(probeHandler)
	syntheticCreator(t, access, func(LogType, HandlerCreatorOptions) (clog.Handler, error) { return h, nil })
	syntheticCreator(t, failure, func(LogType, HandlerCreatorOptions) (clog.Handler, error) {
		return nil, errors.New("synthetic failure")
	})
	g := &Instance{config: &Config{AccessLogType: access, ErrorLogType: failure}}
	if g.Start() == nil || h.closes != 1 {
		t.Fatal("partial startup was not rolled back")
	}
	e := new(probeHandler)
	syntheticCreator(t, failure, func(LogType, HandlerCreatorOptions) (clog.Handler, error) { return e, nil })
	if err := g.Start(); err != nil {
		t.Fatal(err)
	}
	if err := g.Close(); err != nil || e.closes != 1 || h.closes != 2 {
		t.Fatal("retry did not create and close both handlers")
	}
}

func TestLoggerNilInputs(t *testing.T) {
	if _, err := New(context.Background(), nil); err == nil {
		t.Fatal("nil config accepted")
	}
	h := new(probeHandler)
	g := &Instance{active: true, config: &Config{}, dns: true, accessLogger: h, errorLogger: h}
	g.Handle(nil)
	g.Handle((*clog.GeneralMessage)(nil))
	g.Handle((*clog.DNSLog)(nil))
	g.Handle((*clog.AccessMessage)(nil))
	if h.messages != 0 {
		t.Fatal("nil message delivered")
	}
}

func TestConcurrentHandlerCreators(t *testing.T) {
	const typ LogType = 203
	creator := func(LogType, HandlerCreatorOptions) (clog.Handler, error) { return new(probeHandler), nil }
	syntheticCreator(t, typ, creator)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			if err := RegisterHandlerCreator(typ, creator); err != nil {
				t.Error(err)
			}
			if h, err := createHandler(typ, HandlerCreatorOptions{}); err != nil || h == nil {
				t.Error("missing handler")
			}
		})
	}
	wg.Wait()
}

func TestHandlerSummary(t *testing.T) {
	if (*Instance)(nil).HandlerSummary() != (HandlerSummary{}) {
		t.Fatal("nil logger has state")
	}
	const typ LogType = 204
	g := &Instance{config: &Config{AccessLogType: typ}}
	off := HandlerSummary{AccessEnabled: true}
	on := HandlerSummary{Active: true, AccessEnabled: true, AccessReady: true}
	h := &probeHandler{onClose: func() {
		if g.HandlerSummary() != off {
			t.Error("handler still visible during close")
		}
	}}
	syntheticCreator(t, typ, func(LogType, HandlerCreatorOptions) (clog.Handler, error) {
		if g.HandlerSummary() != off {
			t.Error("uninitialized handler exposed")
		}
		return h, nil
	})
	if err := g.Start(); err != nil || g.HandlerSummary() != on {
		t.Fatal("unexpected active state")
	}
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			if err := g.Close(); err != nil {
				t.Error(err)
			}
			if err := g.Start(); err != nil {
				t.Error(err)
			}
		})
		wg.Go(func() {
			if got := g.HandlerSummary(); got != on && got != off {
				t.Error("partial state observed")
			}
			g.Handle((*clog.AccessMessage)(nil))
		})
	}
	wg.Wait()
	if err := g.Close(); err != nil || g.HandlerSummary() != off {
		t.Fatal("unexpected stopped state")
	}
}

func TestTypedNilHandler(t *testing.T) {
	const typ LogType = 205
	syntheticCreator(t, typ, func(LogType, HandlerCreatorOptions) (clog.Handler, error) {
		return (*probeHandler)(nil), nil
	})
	g := &Instance{config: &Config{ErrorLogType: typ}}
	if g.Start() == nil || g.HandlerSummary() != (HandlerSummary{ErrorEnabled: true}) {
		t.Fatal("typed nil handler published")
	}
}

type inspectingHandler struct {
	g *Instance
	t *testing.T
}

func (h *inspectingHandler) Handle(clog.Message) {
	if !h.g.TryLock() {
		h.t.Error("handler called under state lock")
		return
	}
	h.g.Unlock()
	if !h.g.HandlerSummary().AccessReady {
		h.t.Error("handler not visible")
	}
}

func TestHandlerCanReadSummary(t *testing.T) {
	g := &Instance{config: &Config{AccessLogType: LogType_Event}, active: true}
	g.accessLogger = &inspectingHandler{g: g, t: t}
	g.Handle(&clog.AccessMessage{})
}

func TestCloseDrainsHandlers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		h := &probeHandler{onHandle: func() { <-release }}
		g := &Instance{config: &Config{ErrorLogType: LogType_Event}, active: true, errorLogger: h}
		go g.Handle(&clog.GeneralMessage{})
		synctest.Wait()
		// Keep the process-wide debug logger outside the synctest bubble.
		done := make(chan struct{}, 1)
		go func() { g.closeHandlers(); done <- struct{}{} }()
		synctest.Wait()
		if g.HandlerSummary().Active || len(done) != 0 || h.closes != 0 {
			t.Fatal("closed handler while message was in flight")
		}
		g.Handle(&clog.GeneralMessage{})
		close(release)
		<-done
		if h.closes != 1 || h.messages != 1 {
			t.Fatal("shutdown accepted new messages or missed cleanup")
		}
	})
}
