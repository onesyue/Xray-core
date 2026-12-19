package grpc

import (
	"context"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/grpc/encoding"
	"github.com/xtls/xray-core/transport/internet/stat"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type testServer[T any] struct {
	grpc.BidiStreamingServer[T, T]
	ctx context.Context
}

func (s testServer[T]) Context() context.Context { return s.ctx }

func TestStreamDiagnostics(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	l := Listener{ctx: t.Context(), handler: func(c stat.Connection) { c.Close() }}
	tun := testServer[encoding.Hunk]{ctx: ctx}
	if err := l.Tun(tun); err != nil || DiagnosticsSnapshot() != (Diagnostics{}) {
		t.Fatal("unexpected disabled counters")
	}
	SetDiagnosticsEnabled(true)
	defer SetDiagnosticsEnabled(false)
	if err := l.Tun(tun); err != nil {
		t.Fatal("stream rejected")
	}
	first := DiagnosticsSnapshot()
	first.Opened++
	SetDiagnosticsEnabled(true)
	if first.Opened == DiagnosticsSnapshot().Opened {
		t.Fatal("snapshot is not detached")
	}

	l.handler = func(stat.Connection) { cancel() }
	if err := l.TunMulti(testServer[encoding.MultiHunk]{ctx: ctx}); err != nil {
		t.Fatal("canceled stream did not exit")
	}
	if err := l.Tun(tun); err != context.Canceled {
		t.Error("already canceled stream accepted")
	}
	expired, stop := context.WithDeadline(t.Context(), time.Unix(1, 0))
	defer stop()
	if _, err := dialgRPC(expired, net.Destination{}, nil); err != context.DeadlineExceeded {
		t.Error("expired dial not rejected")
	}
	want := Diagnostics{Enabled: true, Opened: 2, Closes: 1, Resets: 1, SetupFailures: 2, Timeouts: 1}
	if got := DiagnosticsSnapshot(); got != want {
		t.Fatalf("unexpected counters %+v", got)
	}
	SetDiagnosticsEnabled(false)
	if DiagnosticsSnapshot() != (Diagnostics{}) {
		t.Fatal("disable retained counters")
	}
}

func TestClientCompletionOnce(t *testing.T) {
	SetDiagnosticsEnabled(true)
	defer SetDiagnosticsEnabled(false)
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"deadline", status.Error(codes.DeadlineExceeded, "")},
		{"reset", status.Error(codes.Unavailable, "")},
		{"local", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			closeStream, opts, setup := observeClient(ctx, cancel)
			setup(nil)
			finish := opts[0].(grpc.OnFinishCallOption).OnFinish
			if tc.err != nil {
				finish(tc.err)
			}
			closeStream()
			finish(context.Canceled)
			if ctx.Err() != context.Canceled {
				t.Fatal("close did not cancel stream")
			}
		})
	}
	if got := DiagnosticsSnapshot(); got != (Diagnostics{Enabled: true, Opened: 3, Timeouts: 1, Resets: 1, Closes: 1}) {
		t.Fatalf("unexpected counters %+v", got)
	}
}

func TestClientCreationFailureNotCached(t *testing.T) {
	settings := &internet.MemoryStreamConfig{ProtocolSettings: &Config{}}
	dest := net.TCPDestination(net.DomainAddress("%"), 443)
	for range 2 {
		c, err := getGrpcClient(t.Context(), dest, settings)
		if err == nil {
			c.Close()
			t.Fatal("malformed target accepted")
		}
		if _, ok := globalDialerMap[dialerConf{dest, settings}]; ok {
			t.Fatal("failed client cached")
		}
	}
}

func TestEarlyClientCompletion(t *testing.T) {
	SetDiagnosticsEnabled(true)
	defer SetDiagnosticsEnabled(false)
	err := status.Error(codes.DeadlineExceeded, "")
	for _, setupErr := range []error{err, nil} {
		ctx, cancel := context.WithCancel(t.Context())
		closeStream, opts, setup := observeClient(ctx, cancel)
		opts[0].(grpc.OnFinishCallOption).OnFinish(err)
		setup(setupErr)
		closeStream()
		cancel()
	}
	if got := DiagnosticsSnapshot(); got != (Diagnostics{Enabled: true, Opened: 1, SetupFailures: 1, Timeouts: 2}) {
		t.Fatalf("early completion counted twice: %+v", got)
	}
}
