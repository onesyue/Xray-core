package dns

import (
	"context"
	"errors"
	"io"
	stdnet "net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/net"
	featureDNS "github.com/xtls/xray-core/features/dns"
)

type queryServer struct {
	fakeServer
	query func(context.Context) ([]net.IP, uint32, error)
}

func (s queryServer) QueryIP(ctx context.Context, _ string, _ featureDNS.IPOption) ([]net.IP, uint32, error) {
	return s.query(ctx)
}

func queryClient(policy uint32, query func(context.Context) ([]net.IP, uint32, error)) *Client {
	return &Client{
		server: queryServer{query: query}, timeoutMs: time.Second, policyID: policy,
		ipOption: &featureDNS.IPOption{IPv4Enable: true},
	}
}

func TestDNSCancelStopsSerialFallback(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first := queryClient(1, func(context.Context) ([]net.IP, uint32, error) {
		cancel()
		return nil, 0, errRecordNotFound
	})
	next := queryClient(2, func(context.Context) ([]net.IP, uint32, error) {
		t.Fatal("fallback called after cancellation")
		return nil, 0, nil
	})
	s := &DNS{ctx: ctx, clients: []*Client{first, next}}
	if _, _, err := s.serialQuery("test.example", *first.ipOption); !errors.Is(err, context.Canceled) {
		t.Fatalf("serial query error = %v", err)
	}
	if _, _, err := s.parallelQuery("test.example", *first.ipOption); !errors.Is(err, context.Canceled) {
		t.Fatalf("parallel query error = %v", err)
	}
}

func TestDNSPerServerTimeoutAllowsFallback(t *testing.T) {
	first := queryClient(1, func(ctx context.Context) ([]net.IP, uint32, error) {
		<-ctx.Done()
		return []net.IP{net.ParseIP("192.0.2.1")}, 10, nil
	})
	first.timeoutMs = time.Millisecond
	next := queryClient(2, func(context.Context) ([]net.IP, uint32, error) {
		return []net.IP{net.ParseIP("192.0.2.2")}, 20, nil
	})
	s := &DNS{ctx: t.Context(), clients: []*Client{first, next}}
	ips, ttl, err := s.serialQuery("test.example", *first.ipOption)
	if err != nil || len(ips) != 1 || ttl != 20 {
		t.Fatalf("fallback = %v, %d, %v", ips, ttl, err)
	}
}

func TestDNSParallelFallbackOrder(t *testing.T) {
	clients := []*Client{queryClient(1, nil), queryClient(2, nil), queryClient(2, nil)}
	for _, primaryOK := range []bool{true, false} {
		results := make(chan queryResult, len(clients))
		answer := []net.IP{net.ParseIP("192.0.2.2")}
		results <- queryResult{index: 2, ips: answer, ttl: 10}
		results <- queryResult{index: 1, ips: answer, ttl: 20}
		want := uint32(10)
		if primaryOK {
			results <- queryResult{index: 0, ips: answer, ttl: 30}
			want = 30
		} else {
			results <- queryResult{index: 0, err: featureDNS.ErrEmptyResponse}
		}
		ips, ttl, err := collectResults(t.Context(), "test.example", clients, results)
		if err != nil || len(ips) != 1 || ttl != want {
			t.Fatalf("primary success %t, got %v, %d, %v", primaryOK, ips, ttl, err)
		}
	}
}

func TestDNSParallelCancelsOutstandingQueries(t *testing.T) {
	for i := range 32 {
		ctx, cancel := context.WithCancel(t.Context())
		started := make(chan struct{})
		stopped := make(chan error, 1)
		loser := queryClient(2, func(ctx context.Context) ([]net.IP, uint32, error) {
			close(started)
			<-ctx.Done()
			stopped <- ctx.Err()
			return nil, 0, ctx.Err()
		})
		first := queryClient(1, func(context.Context) ([]net.IP, uint32, error) {
			<-started
			if i%2 == 0 {
				cancel()
			}
			return []net.IP{net.ParseIP("192.0.2.1")}, 60, nil
		})
		s := &DNS{ctx: ctx, clients: []*Client{first, loser}}
		ips, _, err := s.parallelQuery("test.example", *first.ipOption)
		stopErr := <-stopped
		cancel()
		if !errors.Is(stopErr, context.Canceled) {
			t.Fatalf("outstanding resolver stopped with %v", stopErr)
		}
		if i%2 == 0 && !errors.Is(err, context.Canceled) || i%2 != 0 && (err != nil || len(ips) != 1) {
			t.Fatalf("query %d = %v, %v", i, ips, err)
		}
	}
}

type localLookup struct {
	featureDNS.Client
	lookup func() ([]net.IP, uint32, error)
}

func (s localLookup) LookupIP(string, featureDNS.IPOption) ([]net.IP, uint32, error) {
	return s.lookup()
}

func TestLocalNameserverCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		option := featureDNS.IPOption{IPv4Enable: true}
		release := make(chan struct{})
		defer close(release)
		var calls int
		s := &LocalNameServer{
			client: localLookup{lookup: func() ([]net.IP, uint32, error) {
				calls++
				<-release
				return []net.IP{net.ParseIP("192.0.2.1")}, 1, nil
			}},
			slots: make(chan struct{}, 1),
		}
		for range 32 {
			ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
			ips, ttl, err := s.QueryIP(ctx, "test.example", option)
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) || ips != nil || ttl != 0 {
				t.Fatalf("expired lookup = %v, %d, %v", ips, ttl, err)
			}
		}
		synctest.Wait()
		if calls != 1 {
			t.Fatalf("started %d blocking lookups", calls)
		}
	})
}

func TestLocalNameserverErrors(t *testing.T) {
	option := featureDNS.IPOption{IPv4Enable: true}
	var zero LocalNameServer
	if _, _, err := zero.QueryIP(t.Context(), "127.0.0.1", option); err == nil {
		t.Fatal("uninitialized local resolver returned success")
	}
	s := NewLocalNameServer()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := s.QueryIP(ctx, "127.0.0.1", option); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled lookup = %v", err)
	}
	if _, _, err := s.QueryIP(t.Context(), "127.0.0.1", featureDNS.IPOption{IPv6Enable: true}); !errors.Is(err, featureDNS.ErrEmptyResponse) {
		t.Fatalf("missing address family = %v", err)
	}
	var dnsErr *stdnet.DNSError
	if _, _, err := s.QueryIP(t.Context(), " ", option); !errors.As(err, &dnsErr) || !dnsErr.IsNotFound {
		t.Fatalf("invalid host = %v", err)
	}
	client := NewLocalDNSClient(option)
	ips, ttl, err := client.QueryIP(t.Context(), "127.0.0.1", option)
	if err != nil || ttl != featureDNS.DefaultTTL || len(ips) != 1 || !ips[0].Equal(net.ParseIP("127.0.0.1")) {
		t.Fatalf("default local client = %v, %d, %v", ips, ttl, err)
	}
}

func TestDNSFallbackErrorClassification(t *testing.T) {
	code := featureDNS.RCodeError(3)
	for _, tc := range []struct {
		errs []error
		want error
	}{
		{[]error{context.DeadlineExceeded, code}, code},
		{[]error{io.ErrUnexpectedEOF, code}, code},
		{[]error{featureDNS.ErrEmptyResponse, context.DeadlineExceeded}, featureDNS.ErrEmptyResponse},
		{[]error{errRecordNotFound, context.DeadlineExceeded}, context.DeadlineExceeded},
		{[]error{errRecordNotFound}, errRecordNotFound},
	} {
		got := mergeQueryErrors("test.example", tc.errs)
		if !errors.Is(got, tc.want) || featureDNS.RCodeFromError(got) != featureDNS.RCodeFromError(tc.want) {
			t.Fatalf("merged %v = %v, want %v", tc.errs, got, tc.want)
		}
	}
}

func TestDNSParallelSkippedFakeDoesNotMaskRCode(t *testing.T) {
	code := featureDNS.RCodeError(3)
	first := queryClient(1, func(context.Context) ([]net.IP, uint32, error) {
		return nil, 0, code
	})
	s := &DNS{ctx: t.Context(), clients: []*Client{first, {server: &FakeDNSServer{}, policyID: 2}}}
	if _, _, err := s.parallelQuery("test.example", *first.ipOption); featureDNS.RCodeFromError(err) != 3 {
		t.Fatalf("parallel query = %v", err)
	}
}
