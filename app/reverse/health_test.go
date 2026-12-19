package reverse

import (
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/mux"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/pipe"
)

func healthClient(t *testing.T, capacity uint32) *mux.ClientWorker {
	t.Helper()
	reader, _ := pipe.New()
	_, writer := pipe.New()
	c, err := mux.NewClientWorker(transport.Link{Reader: reader, Writer: writer}, mux.ClientStrategy{MaxConcurrency: capacity})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestPortalHealthSnapshot(t *testing.T) {
	p := &Portal{tag: "edge", picker: &StaticMuxPicker{}}
	r := &Reverse{portals: []*Portal{p, {tag: "empty", picker: &StaticMuxPicker{}}}}
	full, err := NewPortalWorker(healthClient(t, 1))
	if err != nil {
		t.Fatal(err)
	}
	defer full.control.Close()
	defer full.timer.SetTimeout(0)
	p.picker.AddWorker(full)
	p.picker.AddWorker(&PortalWorker{client: healthClient(t, 0), draining: true})
	closed := healthClient(t, 0)
	closed.Close()
	p.picker.AddWorker(&PortalWorker{client: closed})

	want := PortalHealth{Tag: "edge", Workers: 3, Closed: 1, Full: 1, WithCapacity: 1, ActiveConnections: 1}
	got := r.PortalHealth()
	if len(got) != 2 || got[0] != want || got[1] != (PortalHealth{Tag: "empty"}) {
		t.Fatalf("unexpected portal health: %+v", got)
	}
	got[0] = PortalHealth{}
	if h := p.HealthSnapshot(); h != want {
		t.Fatalf("snapshot modified the worker list: %+v", h)
	}
}

func TestConcurrentPortalHealth(t *testing.T) {
	p := &Portal{picker: &StaticMuxPicker{}}
	var wg sync.WaitGroup
	for range 16 {
		c := healthClient(t, 0)
		wg.Go(func() {
			p.picker.AddWorker(&PortalWorker{client: c})
			c.Close()
		})
		h := p.HealthSnapshot()
		if h.Closed+h.Full+h.WithCapacity != h.Workers {
			t.Errorf("inconsistent snapshot: %+v", h)
		}
	}
	wg.Wait()
	if h := p.HealthSnapshot(); h.Workers != 16 || h.Closed != 16 {
		t.Fatalf("lost workers: %+v", h)
	}
}
