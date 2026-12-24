package drain_test

import (
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/xtls/xray-core/common/drain"
)

type drainerSnapshot struct {
	Kind      string
	Nil       bool
	DrainSize int
}

// Inspect known drainers without invoking methods or reading from a stream.
func snapshotDrainer(d drain.Drainer) drainerSnapshot {
	switch v := d.(type) {
	case nil:
		return drainerSnapshot{Nil: true}
	case *drain.BehaviorSeedLimitedDrainer:
		if v == nil {
			return drainerSnapshot{Kind: "limited", Nil: true}
		}
		return drainerSnapshot{Kind: "limited", DrainSize: v.DrainSize}
	case *drain.NopDrainer:
		return drainerSnapshot{Kind: "nop", Nil: v == nil}
	case drain.NopDrainer:
		return drainerSnapshot{Kind: "nop"}
	default:
		return drainerSnapshot{Kind: "unknown"}
	}
}

func TestDrainerSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name string
		d    drain.Drainer
		want drainerSnapshot
	}{
		{"nil", nil, drainerSnapshot{Nil: true}},
		{"nil limited", (*drain.BehaviorSeedLimitedDrainer)(nil), drainerSnapshot{Kind: "limited", Nil: true}},
		{"nil nop", (*drain.NopDrainer)(nil), drainerSnapshot{Kind: "nop", Nil: true}},
		{"nop pointer", drain.NewNopDrainer(), drainerSnapshot{Kind: "nop"}},
		{"nop value", drain.NopDrainer{}, drainerSnapshot{Kind: "nop"}},
		{"unknown", struct{ drain.Drainer }{}, drainerSnapshot{Kind: "unknown"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := snapshotDrainer(tc.d); got != tc.want {
				t.Fatalf("snapshot = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestLimitedDrainReadBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name  string
		input string
		wrap  func(io.Reader) io.Reader
		left  int
		cause error
	}{
		{"empty", "", iotest.OneByteReader, 0, io.EOF},
		{"early EOF", "ab", iotest.OneByteReader, 0, io.EOF},
		{"short final read with EOF", "ab", iotest.DataErrReader, 0, io.EOF},
		{"exact final read with EOF", "abc", iotest.DataErrReader, 0, nil},
		{"one byte reads", "abcZ", iotest.OneByteReader, 1, nil},
		{"partial read then error", "ab", func(r io.Reader) io.Reader {
			return io.MultiReader(r, iotest.ErrReader(io.ErrClosedPipe))
		}, 0, io.ErrClosedPipe},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			d := &drain.BehaviorSeedLimitedDrainer{DrainSize: 4}
			d.AcknowledgeReceive(1)
			want := drainerSnapshot{Kind: "limited", DrainSize: 3}
			if got := snapshotDrainer(d); got != want {
				t.Fatalf("after acknowledgement = %+v, want %+v", got, want)
			}
			r := strings.NewReader(tc.input)
			err := d.Drain(tc.wrap(r))
			// A complete drain still signals that the connection is unusable.
			if tc.cause == nil {
				if err == nil || !strings.Contains(err.Error(), "drained connection") {
					t.Errorf("expected drained connection, got %v", err)
				}
			} else if !errors.Is(errors.Unwrap(err), tc.cause) {
				t.Errorf("Drain error = %v, want wrapped %v", err, tc.cause)
			}
			if r.Len() != tc.left {
				t.Errorf("unread bytes = %d, want %d", r.Len(), tc.left)
			}
			if got := snapshotDrainer(d); got != want {
				t.Errorf("after Drain = %+v, want %+v", got, want)
			}
		})
	}
}

func TestAcknowledgedDrainLeavesInputUntouched(t *testing.T) {
	d := &drain.BehaviorSeedLimitedDrainer{DrainSize: 3}
	before := snapshotDrainer(d)
	d.AcknowledgeReceive(3)
	r := strings.NewReader("next")
	if err := d.Drain(r); err != nil || r.Len() != 4 {
		t.Fatalf("Drain = %v, unread bytes = %d, want nil and 4", err, r.Len())
	}
	if after := snapshotDrainer(d); before.DrainSize != 3 || after.DrainSize != 0 {
		t.Fatalf("unexpected acknowledgement: %+v -> %+v", before, after)
	}
}
