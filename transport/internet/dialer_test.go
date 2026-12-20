package internet

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/google/go-cmp/cmp"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/net"
)

func TestDialWithLocalAddr(t *testing.T) {
	server, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.LocalHostIP.IP()})
	common.Must(err)
	defer server.Close()

	dest := net.TCPDestination(net.LocalHostIP, net.Port(server.Addr().(*net.TCPAddr).Port))
	conn, err := DialSystem(context.Background(), dest, nil)
	common.Must(err)
	if r := cmp.Diff(conn.RemoteAddr().String(), "127.0.0.1:"+dest.Port.String()); r != "" {
		t.Error(r)
	}
	conn.Close()
}

func TestDialSystemCanceledAdapter(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	late := new(countedConn)
	calls := 0
	installTestDialer(t, func(context.Context, net.Destination, *SocketConfig) (net.Conn, error) {
		calls++
		cancel()
		return late, nil
	})
	dest := net.TCPDestination(net.LocalHostIP, 0)
	for _, cfg := range []*SocketConfig{nil, {}} {
		conn, err := DialSystem(ctx, dest, cfg)
		if conn != nil || !errors.Is(err, context.Canceled) {
			t.Errorf("canceled dial returned %T, %v", conn, err)
		}
	}
	if calls != 1 || late.closes.Load() != 1 {
		t.Errorf("got %d calls and %d closes, want one each", calls, late.closes.Load())
	}
}

func TestRaceDialStopWithPendingFallback(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cancel bool
	}{
		{"caller cancels", true},
		{"primary wins", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				primary, fallback := new(countedConn), new(countedConn)
				release := make(chan struct{})
				started := make(chan struct{}, 3)
				dial := testDialFunc(func(ctx context.Context, dest net.Destination, _ *SocketConfig) (net.Conn, error) {
					started <- struct{}{}
					if dest.Address.Family().IsIPv4() {
						<-release
						return primary, nil
					}
					<-ctx.Done()
					return fallback, nil
				})
				done := make(chan struct{})
				go func() {
					defer close(done)
					ips := []net.IP{net.LocalHostIP.IP(), net.LocalHostIPv6.IP(), net.LocalHostIP.IP()}
					cfg := &SocketConfig{HappyEyeballs: &HappyEyeballsConfig{
						TryDelayMs: 1, MaxConcurrentTry: 2, Interleave: 1,
					}}
					conn, err := tcpRaceDial(ctx, dial, nil, ips, 0, cfg)
					if tc.cancel {
						if conn != nil || !errors.Is(err, context.Canceled) {
							t.Errorf("canceled race returned %T, %v", conn, err)
						}
					} else if conn != primary || err != nil {
						t.Errorf("expected primary winner, got %T, %v", conn, err)
					}
				}()
				<-started
				<-started
				if tc.cancel {
					cancel()
				} else {
					close(release)
				}
				synctest.Wait()
				select {
				case <-done:
				default:
					t.Error("race waited for a losing dial")
				}
				if tc.cancel {
					close(release)
					synctest.Wait()
				} else {
					primary.Close()
				}
				if len(started) != 0 || primary.closes.Load() != 1 || fallback.closes.Load() != 1 {
					t.Errorf("extra attempts = %d, closes = (%d, %d)", len(started), primary.closes.Load(), fallback.closes.Load())
				}
			})
		})
	}
}

func TestRaceDialInvalidInputs(t *testing.T) {
	ips := []net.IP{net.LocalHostIP.IP(), net.LocalHostIPv6.IP()}
	valid := &SocketConfig{HappyEyeballs: &HappyEyeballsConfig{MaxConcurrentTry: 1}}
	for _, tc := range []struct {
		name string
		ips  []net.IP
		cfg  *SocketConfig
	}{
		{"missing socket options", ips, nil},
		{"missing race options", ips, &SocketConfig{}},
		{"zero limit", ips, &SocketConfig{HappyEyeballs: &HappyEyeballsConfig{}}},
		{"delay overflow", ips, &SocketConfig{HappyEyeballs: &HappyEyeballsConfig{MaxConcurrentTry: 1, TryDelayMs: math.MaxUint64}}},
		{"empty", nil, valid},
		{"one valid address", []net.IP{nil, {1}, ips[0]}, valid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dial := testDialFunc(func(context.Context, net.Destination, *SocketConfig) (net.Conn, error) {
				t.Error("unexpected dial")
				return nil, context.Canceled
			})
			if conn, err := tcpRaceDial(t.Context(), dial, nil, tc.ips, 0, tc.cfg); conn != nil || err == nil {
				t.Errorf("invalid race returned %T, %v", conn, err)
			}
		})
	}
}

func TestFileLockerLifecycle(t *testing.T) {
	path := filepath.Join(t.TempDir(), "socket.lock")
	locker := &FileLocker{path: path}
	if runtime.GOOS == "windows" {
		if err := locker.Acquire(); err != nil {
			t.Fatal(err)
		}
		locker.Release()
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("Windows lock should be a no-op")
		}
		return
	}
	if err := os.WriteFile(path, []byte("existing"), 0o600); err != nil {
		t.Fatal(err)
	}
	locker.Release()
	if err := locker.Acquire(); err != nil {
		t.Fatal(err)
	}
	defer locker.Release()
	if data, err := os.ReadFile(path); err != nil || string(data) != "existing" {
		t.Fatalf("existing lock file changed, read error = %v", err)
	}
	// A replacement path must neither be locked again nor removed on release.
	if err := os.Rename(path, path+".old"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := locker.Acquire(); err == nil {
		t.Fatal("acquired twice")
	}
	var wg sync.WaitGroup
	wg.Go(locker.Release)
	wg.Go(locker.Release)
	wg.Wait()
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := locker.Acquire(); err != nil {
		t.Fatal(err)
	}
	locker.Release()
	if after, err := os.Stat(path); err != nil || !os.SameFile(before, after) {
		t.Error("release must keep the same lock file for other waiters")
	}
}
