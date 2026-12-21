package drain_test

import (
	"errors"
	"io"
	"math"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/xtls/xray-core/common/drain"
	xerrors "github.com/xtls/xray-core/common/errors"
)

func TestInvalidDrainSizes(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		foundation, base, random int
	}{
		{"negative foundation", -1, 1, 1},
		{"zero base", 0, 0, 1},
		{"negative base", 0, -1, 1},
		{"zero random", 0, 1, 0},
		{"negative random", 0, 1, -1},
		{"base overflow", math.MaxInt, 2, 1},
		{"random overflow", math.MaxInt - 1, 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, err := drain.NewBehaviorSeedLimitedDrainer(1, tc.foundation, tc.base, tc.random)
			if err == nil || d != nil {
				t.Fatalf("constructor returned %v, %v for invalid sizes", d, err)
			}
		})
	}
}

type intermittentReader struct {
	calls int
	every int
}

func (r *intermittentReader) Read(p []byte) (int, error) {
	r.calls++
	if r.calls > 200 {
		return 0, io.ErrClosedPipe // Fail an unbounded loop without hanging the test.
	}
	if r.every == 0 || r.calls%r.every != 0 {
		return 0, nil
	}
	p[0] = 'x'
	return 1, nil
}

func TestDrainMaxIntBudget(t *testing.T) {
	d, err := drain.NewBehaviorSeedLimitedDrainer(1, math.MaxInt, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	d.AcknowledgeReceive(math.MaxInt - 2)
	r := strings.NewReader("abZ")
	if err := d.Drain(r); err == nil || errors.Unwrap(err) != nil || r.Len() != 1 {
		t.Fatalf("drain error = %v, bytes left = %d", err, r.Len())
	}
	if got, ok := drain.Inspect(d); !ok || got.RemainingBytes != 2 {
		t.Fatalf("drain changed budget: %+v", got)
	}
}

func TestNilDrainInputs(t *testing.T) {
	var missing *drain.BehaviorSeedLimitedDrainer
	missing.AcknowledgeReceive(1)
	if err := missing.Drain(nil); err != nil {
		t.Fatal(err)
	}
	for _, d := range []drain.Drainer{nil, missing, (*drain.NopDrainer)(nil)} {
		if err := drain.WithError(d, nil, io.ErrClosedPipe); err != io.ErrClosedPipe {
			t.Fatalf("WithError(%T) replaced cause with %v", d, err)
		}
	}
	for _, r := range []io.Reader{nil, (*strings.Reader)(nil)} {
		d := &drain.BehaviorSeedLimitedDrainer{DrainSize: 1}
		if err := d.Drain(r); errors.Unwrap(err) == nil {
			t.Fatalf("missing reader %T: want a wrapped error, got %v", r, err)
		}
		d.AcknowledgeReceive(1)
		if err := d.Drain(r); err != nil {
			t.Fatalf("exhausted budget: %v", err)
		}
	}
}

func TestDrainNoProgress(t *testing.T) {
	d := &drain.BehaviorSeedLimitedDrainer{DrainSize: 2}
	stalled := new(intermittentReader)
	if err := d.Drain(stalled); !errors.Is(err, io.ErrNoProgress) || stalled.calls != 100 {
		t.Fatalf("stalled reader returned %v after %d calls", err, stalled.calls)
	}
	// A successful read resets the empty-read budget.
	slow := &intermittentReader{every: 100}
	if err := d.Drain(slow); err == nil || errors.Unwrap(err) != nil || slow.calls != 200 {
		t.Fatalf("intermittent reader returned %v after %d calls", err, slow.calls)
	}
}

type invalidCountReader int

func (r invalidCountReader) Read([]byte) (int, error) {
	return int(r), io.EOF
}

func TestDrainInvalidReadCount(t *testing.T) {
	d := &drain.BehaviorSeedLimitedDrainer{DrainSize: 2}
	for _, count := range []invalidCountReader{-1, 3} {
		err := d.Drain(count)
		if err == nil || errors.Unwrap(err) == nil || errors.Is(err, io.EOF) {
			t.Fatalf("invalid count %d returned %v", count, err)
		}
	}
}

func TestWithErrorPreservesCause(t *testing.T) {
	d := &drain.BehaviorSeedLimitedDrainer{DrainSize: 2}
	err := drain.WithError(d, iotest.ErrReader(io.ErrClosedPipe), nil)
	if !errors.Is(err, io.ErrClosedPipe) || xerrors.Cause(err) != io.ErrClosedPipe {
		t.Fatalf("lost drain error: %v", err)
	}
	var missing *xerrors.Error
	err = drain.WithError(d, iotest.ErrReader(io.ErrClosedPipe), missing)
	if !errors.Is(err, io.ErrClosedPipe) || xerrors.Cause(err) != io.ErrClosedPipe {
		t.Fatalf("typed nil masked drain error: %v", err)
	}
	original := xerrors.New("primary").Base(io.ErrUnexpectedEOF)
	err = drain.WithError(d, iotest.ErrReader(io.ErrClosedPipe), original)
	if errors.Unwrap(err) != original || xerrors.Cause(err) != io.ErrUnexpectedEOF || !strings.Contains(err.Error(), io.ErrClosedPipe.Error()) {
		t.Fatalf("lost original error or drain context: %v", err)
	}
	r := strings.NewReader("abc")
	err = drain.WithError(d, r, original)
	if errors.Unwrap(err) != original || r.Len() != 1 {
		t.Fatalf("wrapped drain returned %v with %d bytes left", err, r.Len())
	}
}

func TestAcknowledgeReceive(t *testing.T) {
	for _, tc := range []struct {
		name                string
		initial, size, want int
	}{
		{"negative", 3, -1, 3},
		{"zero", 3, 0, 3},
		{"partial", 3, 1, 2},
		{"exact", 3, 3, 0},
		{"excess", 3, math.MaxInt, 0},
		{"exhausted", 0, 1, 0},
		{"negative balance", math.MinInt, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := &drain.BehaviorSeedLimitedDrainer{DrainSize: tc.initial}
			d.AcknowledgeReceive(tc.size)
			if d.DrainSize != tc.want {
				t.Fatalf("remaining bytes = %d, want %d", d.DrainSize, tc.want)
			}
		})
	}
}

func TestDrainBehavior(t *testing.T) {
	d, err := drain.NewBehaviorSeedLimitedDrainer(1, 3, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	d.AcknowledgeReceive(1)
	r := strings.NewReader("abc")
	if err := d.Drain(r); err == nil || !strings.Contains(err.Error(), "drained connection") || r.Len() != 1 {
		t.Fatalf("drain returned %v with %d bytes left", err, r.Len())
	}
	if err := d.Drain(r); !errors.Is(err, io.EOF) {
		t.Fatalf("short drain error = %v, want wrapped EOF", err)
	}

	empty, err := drain.NewBehaviorSeedLimitedDrainer(1, 0, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, noRead := range []drain.Drainer{empty, &drain.BehaviorSeedLimitedDrainer{DrainSize: -1}} {
		r := strings.NewReader("x")
		if err := drain.WithError(noRead, r, io.ErrUnexpectedEOF); err != io.ErrUnexpectedEOF || r.Len() != 1 {
			t.Fatalf("inactive drain returned %v with %d bytes left", err, r.Len())
		}
	}
}
