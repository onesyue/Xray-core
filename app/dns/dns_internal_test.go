package dns

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/net"
	feature_dns "github.com/xtls/xray-core/features/dns"
)

type waitingNameServer struct {
	fakeServer
	started chan context.Context
}

func (waitingNameServer) IsDisableCache() bool { return true }

func (s waitingNameServer) QueryIP(ctx context.Context, _ string, _ feature_dns.IPOption) ([]net.IP, uint32, error) {
	s.started <- ctx
	<-ctx.Done()
	return nil, 0, ctx.Err()
}

func TestOutboundLookupContext(t *testing.T) {
	for _, mode := range []string{"serial", "parallel", "script"} {
		t.Run(mode, func(t *testing.T) {
			hosts, err := NewStaticHosts(nil)
			if err != nil {
				t.Fatal(err)
			}
			opt := feature_dns.IPOption{IPv4Enable: true}
			started := make(chan context.Context, 1)
			server := &DNS{
				ctx: t.Context(), hosts: hosts, ipOption: &opt, enableParallelQuery: mode == "parallel",
				clients: []*Client{{ipOption: &opt, timeoutMs: time.Minute, server: waitingNameServer{started: started}}},
			}
			if mode == "script" {
				path := filepath.Join(t.TempDir(), "lookup.lua")
				script := `local server = require("xray.dns").Servers[1]
function HandleDNSQuery(...) return server:Query(...) end`
				if err := os.WriteFile(path, []byte(script), 0o600); err != nil {
					t.Fatal(err)
				}
				server.script, err = newScriptEngine(path)
				if err != nil {
					t.Fatal(err)
				}
				if err := server.script.start(server); err != nil {
					t.Fatal(err)
				}
				defer server.script.close()
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			deadline, _ := ctx.Deadline()
			done := make(chan error, 1)
			go func() {
				_, _, err := server.LookupIPContext(ctx, "dial.invalid", opt)
				done <- err
			}()
			var query context.Context
			select {
			case err := <-done:
				t.Fatalf("lookup returned before reaching resolver: %v", err)
			case query = <-started:
			case <-ctx.Done():
				t.Fatal("resolver did not start")
			}
			if got, ok := query.Deadline(); !ok || !got.Equal(deadline) {
				t.Errorf("resolver deadline %v, want %v", got, deadline)
			}
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Errorf("got %v, want cancellation", err)
			}
			select {
			case <-query.Done():
			case <-time.After(time.Second):
				t.Fatal("query still active after caller cancellation")
			}
			if !errors.Is(query.Err(), context.Canceled) || server.ctx.Err() != nil || !time.Now().Before(deadline) {
				t.Errorf("query %v, server %v, remaining %v", query.Err(), server.ctx.Err(), time.Until(deadline))
			}
		})
	}
}

// fakeServer stands in for any name server that is not the system resolver.
type fakeServer struct{}

func (fakeServer) Name() string         { return "fake" }
func (fakeServer) IsDisableCache() bool { return false }
func (fakeServer) QueryIP(context.Context, string, feature_dns.IPOption) ([]net.IP, uint32, error) {
	return nil, 0, nil
}

// Callers that are about to redirect the system resolver rely on this to tell
// whether any resolution path could still reach the system resolver, so the
// mixed shape has to be reported as reachable: a domain-specific rule can
// select the system resolver even when an independent upstream also exists.
func TestMayUseSystemResolver(t *testing.T) {
	tests := []struct {
		name    string
		clients []*Client
		want    bool
	}{
		{
			name: "no clients at all",
			want: true,
		},
		{
			name:    "only the system resolver",
			clients: []*Client{{server: NewLocalNameServer()}},
			want:    true,
		},
		{
			name:    "the system resolver alongside an independent name server",
			clients: []*Client{{server: fakeServer{}}, {server: NewLocalNameServer()}},
			want:    true,
		},
		{
			name:    "only independent name servers",
			clients: []*Client{{server: fakeServer{}}},
			want:    false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := &DNS{clients: tt.clients}
			if got := server.MayUseSystemResolver(); got != tt.want {
				t.Errorf("MayUseSystemResolver() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestDefaultLocalDNSContext(t *testing.T) {
	opt := feature_dns.IPOption{IPv4Enable: true}
	client := NewLocalDNSClient(opt)
	host := net.LocalHostIP.String()
	ips, _, err := client.QueryIP(t.Context(), host, opt)
	if err != nil || len(ips) != 1 || !ips[0].Equal(net.LocalHostIP.IP()) {
		t.Errorf("local lookup returned %v, %v", ips, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if ips, _, err := client.QueryIP(ctx, host, opt); ips != nil || !errors.Is(err, context.Canceled) {
		t.Errorf("canceled lookup returned %v, %v", ips, err)
	}
}
