package diagnostics_test

import (
	"context"
	"fmt"
	"io"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/proxy/shadowsocks/diagnostics"
)

func TestCloseReasons(t *testing.T) {
	var d diagnostics.Counters
	for _, err := range []error{nil, io.EOF, context.Canceled, context.DeadlineExceeded, io.ErrUnexpectedEOF} {
		if err != nil {
			err = fmt.Errorf("synthetic: %w", err)
		}
		d.Closed(net.Network_TCP, err)
	}
	d.Closed(net.Network_UDP, io.ErrClosedPipe)
	want := diagnostics.Snapshot{
		TCP: diagnostics.CloseReasons{Clean: 1, Canceled: 1, Timeout: 1, Failed: 2},
		UDP: diagnostics.CloseReasons{Failed: 1},
	}
	if got := d.Snapshot(); got != want {
		t.Fatalf("unexpected counters %+v", got)
	}
	var off *diagnostics.Counters
	off.Record(diagnostics.AuthRejected)
	off.Closed(net.Network_UDP, nil)
}

func TestConcurrentSnapshot(t *testing.T) {
	var d diagnostics.Counters
	var workers sync.WaitGroup
	const n = 32
	for range n {
		workers.Go(func() {
			d.Record(diagnostics.ReplayError)
			d.Closed(net.Network_UDP, nil)
			s := d.Snapshot()
			if s.ReplayErrors < s.UDP.Clean {
				t.Error("inconsistent snapshot")
			}
			s.UDP.Clean = 0
		})
	}
	workers.Wait()
	if s := d.Snapshot(); s.ReplayErrors != n || s.UDP.Clean != n {
		t.Fatalf("unexpected counters %+v", s)
	}
}
