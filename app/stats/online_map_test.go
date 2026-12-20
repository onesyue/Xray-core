package stats_test

import (
	"sync"
	"testing"

	. "github.com/xtls/xray-core/app/stats"
)

func TestOnlineMapDiagnostics(t *testing.T) {
	var absent *OnlineMap
	if absent.DiagnosticSnapshot(true) != (OnlineMapSnapshot{}) {
		t.Fatal("missing online map reported entries")
	}
	om := NewOnlineMap()
	om.AddIP("first")
	om.AddIP("first")
	om.AddIP("second")
	if om.DiagnosticSnapshot(false) != (OnlineMapSnapshot{}) {
		t.Fatal("disabled snapshot exposed online entries")
	}
	want := OnlineMapSnapshot{Entries: 2, References: 3}
	if got := om.DiagnosticSnapshot(true); got != want {
		t.Fatalf("online map snapshot = %+v, want %+v", got, want)
	}

	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 50 {
				om.AddIP("shared")
				s := om.DiagnosticSnapshot(true)
				if s.Entries != 3 || s.References < 4 || s.References > 7 {
					t.Errorf("inconsistent snapshot: %+v", s)
				}
				om.RemoveIP("shared")
			}
		})
	}
	wg.Wait()
	if om.Count() != 2 || om.DiagnosticSnapshot(true) != want {
		t.Fatal("unbalanced online references")
	}
}
