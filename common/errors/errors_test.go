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
