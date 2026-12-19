package drain_test

import (
	"errors"
	"io"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/xtls/xray-core/common/drain"
)

func TestStatsDrainer(t *testing.T) {
	d := drain.WithStats(&drain.BehaviorSeedLimitedDrainer{DrainSize: 5})
	d.AcknowledgeReceive(-1)
	d.AcknowledgeReceive(2)
	r := strings.NewReader("abcde")
	if err := d.Drain(r); err == nil || !strings.HasSuffix(err.Error(), "drained connection") || r.Len() != 2 {
		t.Fatalf("drain returned %v with %d bytes left", err, r.Len())
	}
	want := drain.Stats{AcknowledgedBytes: 2, DrainCalls: 1, DrainedBytes: 3}
	if got := d.Snapshot(); got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	if err := d.Drain(r); !errors.Is(err, io.EOF) {
		t.Fatalf("short drain returned %v, want wrapped EOF", err)
	}
	want.DrainCalls, want.DrainedBytes = 2, 5
	if got := d.Snapshot(); got != want {
		t.Errorf("after short drain: got %+v, want %+v", got, want)
	}
}

func TestSnapshotDuringDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := drain.WithStats(&drain.BehaviorSeedLimitedDrainer{DrainSize: 1})
		r, w := io.Pipe()
		defer r.Close()
		go func() {
			if err := d.Drain(r); !errors.Is(err, io.EOF) {
				t.Errorf("drain returned %v, want wrapped EOF", err)
			}
		}()
		synctest.Wait()
		if got := d.Snapshot(); got != (drain.Stats{}) {
			t.Errorf("unfinished drain counted: %+v", got)
		}
		w.Close()
		synctest.Wait()
		if got := d.Snapshot(); got != (drain.Stats{DrainCalls: 1}) {
			t.Errorf("after EOF: %+v", got)
		}
	})
}
