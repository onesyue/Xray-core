package base

import "testing"

func TestConcurrentExitStatus(t *testing.T) {
	initial := GetExitStatus()
	t.Cleanup(func() {
		exitMu.Lock()
		exitStatus = initial
		exitMu.Unlock()
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 1; i <= 100; i++ {
			SetExitStatus(i)
		}
	}()
	previous := initial
	for range 100 {
		if status := GetExitStatus(); status < previous {
			t.Errorf("exit status decreased from %d to %d", previous, status)
		} else {
			previous = status
		}
	}
	<-done
	SetExitStatus(1)
	if status := GetExitStatus(); status != 100 {
		t.Fatalf("exit status = %d, want 100", status)
	}
}
