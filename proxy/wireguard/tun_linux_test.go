//go:build linux

package wireguard

import (
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"golang.zx2c4.com/wireguard/tun"
)

type countingDevice struct {
	tun.Device
	closes atomic.Int32
}

func (d *countingDevice) Close() error {
	d.closes.Add(1)
	return io.ErrClosedPipe
}

func TestKernelTunCloseOnceBeforeHandleReady(t *testing.T) {
	dev := new(countingDevice)
	k := &kernelTun{Device: dev}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if !errors.Is(k.Close(), io.ErrClosedPipe) {
				t.Error("lost close error")
			}
		})
	}
	wg.Wait()
	if got := dev.closes.Load(); got != 1 {
		t.Fatalf("device closes = %d", got)
	}
}
