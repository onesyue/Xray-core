package dns

import (
	"context"
	"time"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/dns"
	"github.com/xtls/xray-core/features/dns/localdns"
)

// LocalNameServer is an wrapper over local DNS feature.
type LocalNameServer struct {
	client dns.Client
	slots  chan struct{}
}

// QueryIP implements Server.
func (s *LocalNameServer) QueryIP(ctx context.Context, domain string, option dns.IPOption) (ips []net.IP, ttl uint32, err error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if s.client == nil || s.slots == nil {
		return nil, 0, errors.New("uninitialized local DNS server")
	}
	if !option.IPv4Enable && !option.IPv6Enable {
		return nil, 0, dns.ErrEmptyResponse
	}

	start := time.Now()
	// localdns applies the registered dialer controls but has no context API.
	// Bound outstanding system calls and let late answers finish without a receiver.
	select {
	case <-ctx.Done():
		return nil, 0, ctx.Err()
	case s.slots <- struct{}{}:
	}
	done := make(chan result, 1)
	go func() {
		defer func() { <-s.slots }()
		if ctx.Err() != nil {
			return
		}
		ips, ttl, err := s.client.LookupIP(domain, option)
		done <- result{ips, ttl, err}
	}()

	select {
	case <-ctx.Done():
		return nil, 0, ctx.Err()
	case r := <-done:
		ips, ttl, err = r.ips, r.ttl, r.error
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if err != nil {
		return nil, 0, err
	}
	if len(ips) == 0 {
		return nil, 0, dns.ErrEmptyResponse
	}
	errors.LogInfo(ctx, "Localhost got answer: ", domain, " -> ", ips)
	log.Record(&log.DNSLog{Server: s.Name(), Domain: domain, Result: ips, Status: log.DNSQueried, Elapsed: time.Since(start)})
	return ips, ttl, nil
}

// Name implements Server.
func (s *LocalNameServer) Name() string {
	return "localhost"
}

// IsDisableCache implements Server.
func (s *LocalNameServer) IsDisableCache() bool {
	return true
}

// NewLocalNameServer creates localdns server object for directly lookup in system DNS.
func NewLocalNameServer() *LocalNameServer {
	errors.LogInfo(context.Background(), "DNS: created localhost client")
	return &LocalNameServer{
		client: localdns.New(),
		slots:  make(chan struct{}, 64),
	}
}

// NewLocalDNSClient creates localdns client object for directly lookup in system DNS.
func NewLocalDNSClient(ipOption dns.IPOption) *Client {
	return &Client{id: "localhost", server: NewLocalNameServer(), ipOption: &ipOption, timeoutMs: defaultQueryTimeout}
}
