package errors_test

import (
	"io"
	"math"
	"strings"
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
