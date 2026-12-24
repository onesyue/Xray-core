package errors_test

import (
	"errors"
	"io"
	"math"
	"strings"
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"
	. "github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
)

func TestError(t *testing.T) {
	err := New("TestError")
	if v := err.Error(); !strings.Contains(v, "TestError") {
		t.Error("error: ", v)
	}

	err = New("TestError2").Base(io.EOF)
	if v := err.Error(); !strings.Contains(v, "EOF") {
		t.Error("error: ", v)
	}

	err = New("TestError3").Base(io.EOF)
	err = New("TestError4").Base(err)
	if v := err.Error(); !strings.Contains(v, "EOF") {
		t.Error("error: ", v)
	}
}

func TestErrorMessage(t *testing.T) {
	data := []struct {
		err error
		msg string
	}{
		{
			err: New("a").Base(New("b")),
			msg: "common/errors_test: a > common/errors_test: b",
		},
	}

	for _, d := range data {
		if diff := cmp.Diff(d.msg, d.err.Error()); diff != "" {
			t.Error(diff)
		}
	}
}

type countingError struct{ calls int }

func (*countingError) Error() string { panic("诊断不应调用 Error") }

func (e *countingError) Unwrap() error {
	e.calls++
	return io.EOF
}

func TestCauseUnwrapOnce(t *testing.T) {
	wrapped := new(countingError)
	if Cause(wrapped) != io.EOF || wrapped.calls != 1 {
		t.Fatalf("解包次数为 %d，预期只解包一次并返回根因", wrapped.calls)
	}
}

func TestNilErrorAndCause(t *testing.T) {
	var missing *Error
	if missing.Error() != "" || missing.Unwrap() != nil || missing.Base(io.EOF) != nil || Cause(missing) != nil || Cause(nil) != nil {
		t.Fatal("空错误应保持为空")
	}
	a, b := New("甲"), New("乙")
	a.Base(b)
	b.Base(a)
	if Cause(a) != a {
		t.Fatal("循环链应停在重复的错误上")
	}
}

func TestTypedNilWrapping(t *testing.T) {
	var missing *countingError
	wrapped := New("outer").Base(io.EOF)
	if wrapped.Base(missing) != wrapped || errors.Unwrap(wrapped) != nil || Cause(wrapped) != wrapped {
		t.Fatal("typed nil did not clear the previous cause")
	}
	if got := wrapped.Error(); got != "common/errors_test: outer" {
		t.Fatalf("unexpected message %q", got)
	}
	if Combine(nil, missing) != nil {
		t.Fatal("typed nil counted as a failure")
	}
	if err := Combine(missing, io.EOF); !AllEqual(io.EOF, err) || err.Error() != "multierr: EOF | " {
		t.Fatalf("unexpected combined error %v", err)
	}
}

type nilCauseWrapper struct{ error }

func (w *nilCauseWrapper) Unwrap() error { return w.error }

func TestCauseStopsBeforeNil(t *testing.T) {
	var missing *countingError
	for _, inner := range []error{nil, missing} {
		last := &nilCauseWrapper{inner}
		if got := Cause(New("outer").Base(last)); got != last {
			t.Fatalf("Cause returned %T, want the last non-nil wrapper", got)
		}
	}
}

type innerLogHandler struct {
	level log.Severity
	next  log.Handler
	msg   log.Message
}

func (h *innerLogHandler) Severity() log.Severity {
	if h.next != nil {
		log.RegisterHandler(h.next)
	}
	return h.level
}

func (h *innerLogHandler) Handle(msg log.Message) { h.msg = msg }

func TestLogInnerTypedNil(t *testing.T) {
	previous := log.HandlerForSeverity(log.Severity_Unknown)
	t.Cleanup(func() { log.RegisterHandler(previous) })
	handler := &innerLogHandler{level: log.Severity_Debug}
	log.RegisterHandler(handler)

	var missing *countingError
	LogErrorInner(nil, missing, "outer")
	msg := handler.msg.(*log.GeneralMessage)
	err := msg.Content.(*Error)
	if inner := errors.Unwrap(err); inner != nil {
		t.Fatalf("logged error retained a typed nil of type %T", inner)
	}
	if got := msg.String(); got != "[Error] common/errors_test: outer" {
		t.Fatalf("unexpected message %q", got)
	}
}

func TestLogHandlerSwapDuringSeverityCheck(t *testing.T) {
	previous := log.HandlerForSeverity(log.Severity_Unknown)
	t.Cleanup(func() { log.RegisterHandler(previous) })
	next := &innerLogHandler{level: log.Severity_Error}
	first := &innerLogHandler{level: log.Severity_Debug, next: next}
	log.RegisterHandler(first)

	LogDebugInner(nil, io.EOF, "debug")
	if first.msg == nil || next.msg != nil {
		t.Fatal("debug message did not go to the handler that accepted it")
	}
	if err := first.msg.(*log.GeneralMessage).Content.(*Error); errors.Unwrap(err) != io.EOF {
		t.Fatal("logged error lost its cause")
	}
	LogDebug(nil, "filtered")
	if next.msg != nil {
		t.Fatal("replacement handler received a filtered message")
	}
	LogError(nil, "error")
	if next.msg == nil {
		t.Fatal("replacement handler missed the next error")
	}
}

func TestFormatBaseCycle(t *testing.T) {
	a, b := New("first"), New("second")
	a.Base(b)
	b.Base(a)
	const want = "common/errors_test: first > common/errors_test: second > [cycle]"
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if got := a.Error(); got != want || Cause(a) != a {
				t.Errorf("unexpected cycle rendering %q", got)
			}
		})
	}
	wg.Wait()
	if a.Unwrap() != b || b.Unwrap() != a {
		t.Fatal("formatting changed the chain")
	}
}

type cyclicError struct {
	key   any
	calls *int
}

func (cyclicError) Error() string { panic("不应格式化循环错误") }
func (e cyclicError) Unwrap() error {
	*e.calls++
	if *e.calls > 1024 {
		panic("循环解包超过预算")
	}
	return e
}

func TestCauseUntrackableCycle(t *testing.T) {
	for _, tc := range []struct {
		name string
		key  any
	}{
		{"不可比较", []int{1}},
		{"非数值", math.NaN()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			if _, ok := Cause(cyclicError{tc.key, &calls}).(cyclicError); !ok || calls != 1024 {
				t.Fatalf("解包次数为 %d", calls)
			}
		})
	}
	var chain error = io.EOF
	for range 1100 {
		chain = new(Error).Base(chain)
	}
	if Cause(chain) != io.EOF {
		t.Fatal("有效的长链不应截断")
	}
}
