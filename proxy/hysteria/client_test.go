package hysteria

import (
	"context"
	"io"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
)

func TestClientRejectsInvalidTarget(t *testing.T) {
	c := &Client{}
	require.Error(t, c.Process(t.Context(), nil, nil))
	ctx := session.ContextWithOutbounds(t.Context(), []*session.Outbound{nil})
	require.Error(t, c.Process(ctx, nil, nil))
	for _, target := range []net.Destination{net.TCPDestination(nil, 80), net.UDPDestination(net.LocalHostIP, 0), net.UnixDestination(net.DomainAddress("/socket"))} {
		ob := &session.Outbound{Target: target}
		ctx := session.ContextWithOutbounds(t.Context(), []*session.Outbound{ob})
		require.Error(t, c.Process(ctx, nil, nil))
		require.Empty(t, ob.Name)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, c.Process(ctx, nil, nil), context.Canceled)
}

type blockedDatagram struct {
	resume chan struct{}
	closes int
}

func (d *blockedDatagram) Write(p []byte) (int, error) {
	<-d.resume
	return len(p), nil
}

func (d *blockedDatagram) Close() error {
	d.closes++
	return nil
}

func TestUDPWriterStopDuringWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &blockedDatagram{resume: make(chan struct{})}
		w := &UDPWriter{writer: d}
		done := make(chan error, 1)
		go func() { done <- w.SendMessage(&UDPMessage{Addr: "a:53", FragCount: 1, Data: []byte("x")}) }()
		synctest.Wait()
		w.stop()
		require.Zero(t, d.closes)
		close(d.resume)
		require.NoError(t, <-done)
		w.stop()
		require.Equal(t, 1, d.closes)
	})
}

func TestUDPWriterStop(t *testing.T) {
	w := &UDPWriter{writer: io.Discard, addr: "a:53"}
	b := buf.New()
	b.UDP = &net.Destination{Network: net.Network_UDP, Port: 53}
	require.Error(t, w.WriteMultiBuffer(buf.MultiBuffer{b}))
	require.Nil(t, b.UDP)
	msg := &UDPMessage{Addr: "a:53", FragCount: 1, Data: []byte("hello")}
	require.ErrorIs(t, (&UDPWriter{writer: shortWriter{}}).SendMessage(msg), io.ErrShortWrite)
	var group sync.WaitGroup
	for range 8 {
		group.Go(func() {
			if err := w.SendMessage(msg); err != nil && err != io.ErrClosedPipe {
				t.Errorf("send returned %v", err)
			}
		})
	}
	w.stop()
	group.Wait()
	require.ErrorIs(t, w.SendMessage(msg), io.ErrClosedPipe)
}
