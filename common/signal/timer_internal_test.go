package signal

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestReplacedActivityCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		timer := CancelAfterInactivity(t.Context(), func() {}, time.Hour)
		old, generation := timer.timer, timer.generation
		timer.SetTimeout(2 * time.Hour)
		if old.Stop() {
			t.Fatal("替换后原定时器仍在运行")
		}

		// Simulate an expired callback that obtained the lock after SetTimeout.
		timer.Update()
		timer.check(generation)
		if got := timer.Snapshot(); !got.Active || !got.Updated || got.Timeout != 2*time.Hour {
			t.Fatalf("被替换的回调影响了新周期：%+v", got)
		}
		current := timer.timer
		timer.SetTimeout(0)
		if current.Stop() {
			t.Fatal("立即超时后仍保留定时器")
		}
	})
}
