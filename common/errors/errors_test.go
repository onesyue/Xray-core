package errors_test

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	. "github.com/xtls/xray-core/common/errors"
)

type countingError struct {
	calls int
}

func (*countingError) Error() string { return "wrapper" }

func (e *countingError) Unwrap() error {
	e.calls++
	return io.EOF
}

func TestNilError(t *testing.T) {
	var err *Error
	if errors.Unwrap(err) != nil {
		t.Fatal("unwrapping a nil *Error should return nil")
	}
	if Cause(nil) != nil || Cause(err) != nil {
		t.Fatal("a nil error should have no cause")
	}
	if Cause(New("outer").Base((*countingError)(nil))) != nil {
		t.Fatal("a typed nil wrapper should have no cause")
	}
}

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

func TestCause(t *testing.T) {
	leaf := New("leaf").Base(nil)
	if got := Cause(leaf); got != leaf {
		t.Fatalf("Cause with no inner error = %v, want the original error", got)
	}
	inner := new(countingError)
	err := fmt.Errorf("outer: %w", New("middle").Base(inner))
	if got := Cause(err); got != io.EOF || inner.calls != 1 {
		t.Fatalf("Cause = %v, Unwrap calls = %d, want EOF and one call", got, inner.calls)
	}
}
