package udp_test

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol/udp"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"
	. "github.com/xtls/xray-core/transport/internet/udp"
	"github.com/xtls/xray-core/transport/pipe"
)

type TestDispatcher struct {
	OnDispatch func(ctx context.Context, dest net.Destination) (*transport.Link, error)
}

func (d *TestDispatcher) Dispatch(ctx context.Context, dest net.Destination) (*transport.Link, error) {
	return d.OnDispatch(ctx, dest)
}

func (d *TestDispatcher) DispatchLink(ctx context.Context, destination net.Destination, outbound *transport.Link) error {
	return nil
}

func (d *TestDispatcher) Start() error {
	return nil
}

func (d *TestDispatcher) Close() error {
	return nil
}

func (*TestDispatcher) Type() interface{} {
	return routing.DispatcherType()
}

func TestSameDestinationDispatching(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	uplinkReader, uplinkWriter := pipe.New(pipe.WithSizeLimit(1024))
	downlinkReader, downlinkWriter := pipe.New(pipe.WithSizeLimit(1024))

	go func() {
		for {
			data, err := uplinkReader.ReadMultiBuffer()
			if err != nil {
				break
			}
			err = downlinkWriter.WriteMultiBuffer(data)
			common.Must(err)
		}
	}()

	var count uint32
	td := &TestDispatcher{
		OnDispatch: func(ctx context.Context, dest net.Destination) (*transport.Link, error) {
			atomic.AddUint32(&count, 1)
			return &transport.Link{Reader: downlinkReader, Writer: uplinkWriter}, nil
		},
	}
	dest := net.UDPDestination(net.LocalHostIP, 53)

	b := buf.New()
	b.WriteString("abcd")

	var msgCount uint32
	dispatcher := NewDispatcher(td, func(ctx context.Context, packet *udp.Packet) {
		atomic.AddUint32(&msgCount, 1)
	})

	dispatcher.Dispatch(ctx, dest, b)
	for i := 0; i < 5; i++ {
		dispatcher.Dispatch(ctx, dest, b)
	}

	time.Sleep(time.Second)
	cancel()

	if count != 1 {
		t.Error("count: ", count)
	}
	if v := atomic.LoadUint32(&msgCount); v != 6 {
		t.Error("msgCount: ", v)
	}
}

func TestDispatcherLocalTerminationRace(t *testing.T) {
	ctx := t.Context()
	dest := net.UDPDestination(net.LocalHostIP, 5353)

	td := &TestDispatcher{
		OnDispatch: func(ctx context.Context, dest net.Destination) (*transport.Link, error) {
			uplinkReader, uplinkWriter := pipe.New(pipe.WithSizeLimit(4096))
			downlinkReader, downlinkWriter := pipe.New(pipe.WithSizeLimit(4096))
			go func() {
				defer common.Close(downlinkWriter)
				for {
					data, err := uplinkReader.ReadMultiBuffer()
					if err != nil {
						return
					}
					if err := downlinkWriter.WriteMultiBuffer(data); err != nil {
						buf.ReleaseMulti(data)
						return
					}
				}
			}()
			return &transport.Link{Reader: downlinkReader, Writer: uplinkWriter}, nil
		},
	}

	for round := 0; round < 32; round++ {
		d := NewDispatcher(td, func(ctx context.Context, packet *udp.Packet) {
			packet.Payload.Release()
		})
		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			for i := 0; i < 16; i++ {
				b := buf.New()
				b.WriteString("ping")
				d.Dispatch(ctx, dest, b)
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 16; i++ {
				b := buf.New()
				b.WriteString("pong")
				d.Dispatch(ctx, dest, b)
			}
		}()
		go func() {
			defer wg.Done()
			time.Sleep(time.Millisecond)
			d.RemoveRay()
		}()
		wg.Wait()
	}
}

type flakyFirstFailWriter struct {
	writes atomic.Int32
	next   buf.Writer
}

func (w *flakyFirstFailWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	if w.writes.Add(1)%3 == 0 {
		buf.ReleaseMulti(mb)
		return io.ErrClosedPipe
	}
	return w.next.WriteMultiBuffer(mb)
}

func (w *flakyFirstFailWriter) Interrupt() {
	common.Interrupt(w.next)
}

func TestConnEntryClosedRaceOnWriteFailure(t *testing.T) {
	ctx := t.Context()
	dest := net.UDPDestination(net.LocalHostIP, 5354)

	td := &TestDispatcher{
		OnDispatch: func(ctx context.Context, dest net.Destination) (*transport.Link, error) {
			uplinkReader, uplinkWriter := pipe.New(pipe.WithSizeLimit(4096))
			downlinkReader, downlinkWriter := pipe.New(pipe.WithSizeLimit(4096))
			go func() {
				defer common.Close(downlinkWriter)
				for {
					data, err := uplinkReader.ReadMultiBuffer()
					if err != nil {
						return
					}
					if err := downlinkWriter.WriteMultiBuffer(data); err != nil {
						buf.ReleaseMulti(data)
						return
					}
				}
			}()
			return &transport.Link{
				Reader: downlinkReader,
				Writer: &flakyFirstFailWriter{next: uplinkWriter},
			}, nil
		},
	}

	d := NewDispatcher(td, func(ctx context.Context, packet *udp.Packet) {
		packet.Payload.Release()
	})
	defer d.RemoveRay()

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 64 {
				b := buf.New()
				b.WriteString("race-check")
				d.Dispatch(ctx, dest, b)
			}
		}()
	}
	wg.Wait()
}
