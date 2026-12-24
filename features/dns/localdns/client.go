package localdns

import (
	"context"
	stdnet "net"
	"net/netip"
	"strings"
	"syscall"
	"time"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/dns"
	"github.com/xtls/xray-core/transport/internet"
)

// Client is an implementation of dns.Client, which queries localhost for DNS.
type Client struct {
	d *net.Dialer
	r *net.Resolver
}

// Type implements common.HasType.
func (*Client) Type() interface{} {
	return dns.ClientType()
}

// Start implements common.Runnable.
func (*Client) Start() error { return nil }

// Close implements common.Closable.
func (*Client) Close() error { return nil }

// Registration only appends. Copy the slice header under the registration
// lock, then run callbacks without holding it.
func dialerControllers() []func(string, string, syscall.RawConn) error {
	internet.ControllersLock.Lock()
	defer internet.ControllersLock.Unlock()
	return internet.Controllers
}

// LookupIP implements Client.
func (c *Client) LookupIP(host string, option dns.IPOption) ([]net.IP, uint32, error) {
	return c.LookupIPContext(context.Background(), host, option)
}

// LookupIPContext resolves host within the caller's dial budget.
func (c *Client) LookupIPContext(ctx context.Context, host string, option dns.IPOption) ([]net.IP, uint32, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if c == nil {
		return nil, 0, errors.New("nil local DNS client")
	}
	if strings.TrimSpace(host) == "" {
		return nil, 0, &stdnet.DNSError{Err: "no such host", Name: host, IsNotFound: true}
	}

	var ips []net.IP
	var err error
	if len(dialerControllers()) > 0 {
		if c.r == nil {
			return nil, 0, errors.New("missing local DNS resolver")
		}
		ips, err = c.r.LookupIP(ctx, "ip", host)
	} else if ctx.Done() == nil {
		ips, err = net.LookupIP(host)
	} else {
		ips, err = stdnet.DefaultResolver.LookupIP(ctx, "ip", host)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, 0, ctxErr
	}
	if err != nil {
		return nil, 0, err
	}
	parsedIPs := make([]net.IP, 0, len(ips))
	ipv4 := make([]net.IP, 0, len(ips))
	ipv6 := make([]net.IP, 0, len(ips))
	for _, ip := range ips {
		parsed := net.IPAddress(ip)
		if parsed == nil {
			continue
		}
		parsedIP := parsed.IP()
		parsedIPs = append(parsedIPs, parsedIP)

		if len(parsedIP) == net.IPv4len {
			ipv4 = append(ipv4, parsedIP)
		} else {
			ipv6 = append(ipv6, parsedIP)
		}
	}

	switch {
	case option.IPv4Enable && option.IPv6Enable:
		if len(parsedIPs) > 0 {
			return parsedIPs, dns.DefaultTTL, nil
		}
	case option.IPv4Enable:
		if len(ipv4) > 0 {
			return ipv4, dns.DefaultTTL, nil
		}
	case option.IPv6Enable:
		if len(ipv6) > 0 {
			return ipv6, dns.DefaultTTL, nil
		}
	}
	return nil, 0, dns.ErrEmptyResponse
}

// New create a new dns.Client that queries localhost for DNS.
func New() *Client {
	d := &net.Dialer{
		Timeout: time.Second * 16,
		Control: func(network, address string, c syscall.RawConn) error {
			var errs []error
			for _, ctl := range dialerControllers() {
				if err := ctl(network, address, c); err != nil {
					errs = append(errs, err)
				}
			}
			err := errors.Combine(errs...)
			if err != nil {
				errors.LogInfoInner(context.Background(), err, "failed to apply external controller")
			}
			return err
		},
	}

	r := &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
			if internet.IsSkippedDNSServer(address) {
				return nil, errors.New("skipped DNS server ", address)
			}
			// A socket of the server's IP version only needs that version bound
			// to the interface, which a dual-stack one would need both of.
			if ap, err := netip.ParseAddrPort(address); err == nil && (network == "udp" || network == "tcp") {
				if ap.Addr().Unmap().Is4() {
					network += "4"
				} else {
					network += "6"
				}
			}
			return d.DialContext(ctx, network, address)
		},
	}

	return &Client{
		d: d,
		r: r,
	}
}
