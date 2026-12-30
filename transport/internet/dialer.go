package internet

import (
	"context"
	stderrors "errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/dice"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/net/cnc"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/dns"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet/stat"
	"github.com/xtls/xray-core/transport/pipe"
)

// Dialer is the interface for dialing outbound connections.
type Dialer interface {
	// Dial dials a system connection to the given destination.
	Dial(ctx context.Context, destination net.Destination) (stat.Connection, error)

	// DestIpAddress returns the ip of proxy server. It is useful in case of Android client, which prepare an IP before proxy connection is established
	DestIpAddress() net.IP

	// SetOutboundGateway set outbound gateway
	SetOutboundGateway(ctx context.Context, ob *session.Outbound)
}

// dialFunc is an interface to dial network connection to a specific destination.
type dialFunc func(ctx context.Context, dest net.Destination, streamSettings *MemoryStreamConfig) (stat.Connection, error)

var transportDialerCache = make(map[string]dialFunc)

// DialerStats contains process-wide totals. System outcomes count DialSystem
// calls once, including those that use Happy Eyeballs. A primary win is by the
// first address after sorting. Any later address counts as a fallback.
type DialerStats struct {
	SystemSuccesses     uint64
	SystemFailures      uint64
	SystemCancellations uint64

	HappyEyeballsAttempts       uint64
	HappyEyeballsPrimaryWins    uint64
	HappyEyeballsFallbackWins   uint64
	HappyEyeballsFailedAttempts uint64
	// Canceled attempts include outstanding losers when a winner is returned.
	HappyEyeballsCanceledAttempts uint64
	// Canceled races include caller cancellations before the first attempt.
	HappyEyeballsCanceledRaces uint64
	DNSSkipHits                uint64
}

var dialerCounters struct {
	systemSuccesses, systemFailures, systemCancellations atomic.Uint64
	attempts, primaryWins, fallbackWins                  atomic.Uint64
	failedAttempts, canceledAttempts, canceledRaces      atomic.Uint64
	dnsSkipHits                                          atomic.Uint64
}

// GetDialerStats returns a copy. Each counter is read independently and may
// advance while the snapshot is being taken.
func GetDialerStats() DialerStats {
	return DialerStats{
		SystemSuccesses:               dialerCounters.systemSuccesses.Load(),
		SystemFailures:                dialerCounters.systemFailures.Load(),
		SystemCancellations:           dialerCounters.systemCancellations.Load(),
		HappyEyeballsAttempts:         dialerCounters.attempts.Load(),
		HappyEyeballsPrimaryWins:      dialerCounters.primaryWins.Load(),
		HappyEyeballsFallbackWins:     dialerCounters.fallbackWins.Load(),
		HappyEyeballsFailedAttempts:   dialerCounters.failedAttempts.Load(),
		HappyEyeballsCanceledAttempts: dialerCounters.canceledAttempts.Load(),
		HappyEyeballsCanceledRaces:    dialerCounters.canceledRaces.Load(),
		DNSSkipHits:                   dialerCounters.dnsSkipHits.Load(),
	}
}

func isDialCancellation(err error) bool {
	return stderrors.Is(err, context.Canceled) || stderrors.Is(err, context.DeadlineExceeded)
}

// RegisterTransportDialer registers a Dialer with given name.
func RegisterTransportDialer(protocol string, dialer dialFunc) error {
	if _, found := transportDialerCache[protocol]; found {
		return errors.New(protocol, " dialer already registered")
	}
	transportDialerCache[protocol] = dialer
	return nil
}

// Dial dials a internet connection towards the given destination.
func Dial(ctx context.Context, dest net.Destination, streamSettings *MemoryStreamConfig) (stat.Connection, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var dialer dialFunc
	if dest.Network == net.Network_TCP {
		if streamSettings == nil {
			s, err := ToMemoryStreamConfig(nil)
			if err != nil {
				return nil, errors.New("failed to create default stream settings").Base(err)
			}
			streamSettings = s
		}

		protocol := streamSettings.ProtocolName
		dialer = transportDialerCache[protocol]
		if dialer == nil {
			return nil, errors.New(protocol, " dialer not registered")
		}
	} else if dest.Network == net.Network_UDP {
		dialer = transportDialerCache["udp"]
		if dialer == nil {
			return nil, errors.New("UDP dialer not registered")
		}
	} else {
		return nil, errors.New("unknown network ", dest.Network)
	}

	conn, err := dialer(ctx, dest, streamSettings)
	return checkDialResult(ctx, conn, err)
}

// DestIpAddress returns the ip of proxy server. It is useful in case of Android client, which prepare an IP before proxy connection is established
func DestIpAddress() net.IP {
	return effectiveSystemDialer.DestIpAddress()
}

var (
	dnsClient dns.Client
	obm       outbound.Manager
)

func LookupForIP(domain string, strategy DomainStrategy, localAddr net.Address) ([]net.IP, error) {
	return LookupForIPContext(context.Background(), domain, strategy, localAddr)
}

// LookupForIPContext uses the caller's budget for both address families.
func LookupForIPContext(ctx context.Context, domain string, strategy DomainStrategy, localAddr net.Address) ([]net.IP, error) {
	if dnsClient == nil {
		return nil, errors.New("DNS client not initialized")
	}

	ips, err := lookupFamily(ctx, domain, dns.IPOption{
		IPv4Enable: (localAddr == nil && strategy.PreferIP4()) || (localAddr != nil && localAddr.Family().IsIPv4() && (strategy.PreferIP4() || strategy.FallbackIP4())),
		IPv6Enable: (localAddr == nil && strategy.PreferIP6()) || (localAddr != nil && localAddr.Family().IsIPv6() && (strategy.PreferIP6() || strategy.FallbackIP6())),
	})
	if err != nil && strategy.HasFallback() && localAddr == nil {
		return lookupFamily(ctx, domain, dns.IPOption{
			IPv4Enable: strategy.FallbackIP4(),
			IPv6Enable: strategy.FallbackIP6(),
		})
	}
	return ips, err
}

func lookupFamily(ctx context.Context, domain string, opt dns.IPOption) ([]net.IP, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var ips []net.IP
	var err error
	if client, ok := dnsClient.(dns.ContextClient); ok {
		ips, _, err = client.LookupIPContext(ctx, domain, opt)
	} else {
		ips, _, err = dnsClient.LookupIP(domain, opt)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if err != nil {
		return nil, err
	}

	// A resolver may return cached slices. Only allocate if filtering is
	// necessary, and never compact a shared answer in place.
	unusable := func(ip net.IP) bool {
		if ip.To4() != nil {
			return !opt.IPv4Enable
		}
		return len(ip) != net.IPv6len || !opt.IPv6Enable
	}
	if slices.ContainsFunc(ips, unusable) {
		ips = slices.DeleteFunc(slices.Clone(ips), unusable)
	}
	if len(ips) == 0 {
		return nil, dns.ErrEmptyResponse
	}
	return ips, nil
}

func redirect(ctx context.Context, dst net.Destination, obt string, h outbound.Handler) net.Conn {
	errors.LogInfo(ctx, "redirecting request "+dst.String()+" to "+obt)
	outbounds := session.OutboundsFromContext(ctx)
	ctx = session.ContextWithOutbounds(ctx, append(outbounds, &session.Outbound{
		Target:  dst,
		Gateway: nil,
		Tag:     obt,
	})) // add another outbound in session ctx

	ur, uw := pipe.New(pipe.OptionsFromContext(ctx)...)
	dr, dw := pipe.New(pipe.OptionsFromContext(ctx)...)

	go h.Dispatch(context.WithoutCancel(ctx), &transport.Link{Reader: ur, Writer: dw})
	var readerOpt cnc.ConnectionOption
	if dst.Network == net.Network_TCP {
		readerOpt = cnc.ConnectionOutputMulti(dr)
	} else {
		readerOpt = cnc.ConnectionOutputMultiUDP(dr)
	}
	nc := cnc.NewConnection(
		cnc.ConnectionInputMulti(uw),
		readerOpt,
		cnc.ConnectionOnClose(common.ChainedClosable{uw, dw}),
	)
	return nc
}

func checkAddressPortStrategy(ctx context.Context, dest net.Destination, sockopt *SocketConfig) (*net.Destination, error) {
	if sockopt.AddressPortStrategy == AddressPortStrategy_None {
		return nil, nil
	}
	newDest := dest
	var OverridePort, OverrideAddress bool
	var OverrideBy string
	switch sockopt.AddressPortStrategy {
	case AddressPortStrategy_SrvPortOnly:
		OverridePort = true
		OverrideAddress = false
		OverrideBy = "srv"
	case AddressPortStrategy_SrvAddressOnly:
		OverridePort = false
		OverrideAddress = true
		OverrideBy = "srv"
	case AddressPortStrategy_SrvPortAndAddress:
		OverridePort = true
		OverrideAddress = true
		OverrideBy = "srv"
	case AddressPortStrategy_TxtPortOnly:
		OverridePort = true
		OverrideAddress = false
		OverrideBy = "txt"
	case AddressPortStrategy_TxtAddressOnly:
		OverridePort = false
		OverrideAddress = true
		OverrideBy = "txt"
	case AddressPortStrategy_TxtPortAndAddress:
		OverridePort = true
		OverrideAddress = true
		OverrideBy = "txt"
	default:
		return nil, errors.New("unknown AddressPortStrategy")
	}

	if !dest.Address.Family().IsDomain() {
		return nil, nil
	}

	if OverrideBy == "srv" {
		errors.LogDebug(ctx, "query SRV record for "+dest.Address.String())
		parts := strings.SplitN(dest.Address.String(), ".", 3)
		if len(parts) != 3 {
			return nil, errors.New("invalid address format", dest.Address.String())
		}
		_, srvRecords, err := net.DefaultResolver.LookupSRV(ctx, parts[0][1:], parts[1][1:], parts[2])
		if err != nil {
			return nil, errors.New("failed to lookup SRV record").Base(err)
		}
		errors.LogDebug(ctx, "SRV record: "+fmt.Sprintf("addr=%s, port=%d, priority=%d, weight=%d", srvRecords[0].Target, srvRecords[0].Port, srvRecords[0].Priority, srvRecords[0].Weight))
		if OverridePort {
			newDest.Port = net.Port(srvRecords[0].Port)
		}
		if OverrideAddress {
			newDest.Address = net.ParseAddress(srvRecords[0].Target)
		}
		return &newDest, nil
	}
	if OverrideBy == "txt" {
		errors.LogDebug(ctx, "query TXT record for "+dest.Address.String())
		txtRecords, err := net.DefaultResolver.LookupTXT(ctx, dest.Address.String())
		if err != nil {
			errors.LogError(ctx, "failed to lookup SRV record: "+err.Error())
			return nil, errors.New("failed to lookup SRV record").Base(err)
		}
		for _, txtRecord := range txtRecords {
			errors.LogDebug(ctx, "TXT record: "+txtRecord)
			addr_s, port_s, _ := net.SplitHostPort(string(txtRecord))
			addr := net.ParseAddress(addr_s)
			port, err := net.PortFromString(port_s)
			if err != nil {
				continue
			}

			if OverridePort {
				newDest.Port = port
			}
			if OverrideAddress {
				newDest.Address = addr
			}
			return &newDest, nil
		}
	}
	return nil, nil
}

// DialSystem calls system dialer to create a network connection.
func DialSystem(ctx context.Context, dest net.Destination, sockopt *SocketConfig) (net.Conn, error) {
	conn, err := dialSystem(ctx, dest, sockopt)
	switch {
	case err == nil && conn != nil:
		dialerCounters.systemSuccesses.Add(1)
	case isDialCancellation(err):
		dialerCounters.systemCancellations.Add(1)
	default:
		dialerCounters.systemFailures.Add(1)
	}
	return conn, err
}

func dialSystemOnce(ctx context.Context, dialer SystemDialer, src net.Address, dest net.Destination, sockopt *SocketConfig) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conn, err := dialer.Dial(ctx, src, dest, sockopt)
	return checkDialResult(ctx, conn, err)
}

// Both socket creation and transport setup can finish after cancellation
// or return a partial connection. Only hand off a live, successful result.
func checkDialResult(ctx context.Context, conn net.Conn, err error) (net.Conn, error) {
	if ctxErr := ctx.Err(); ctxErr != nil {
		err = ctxErr
	}
	if err != nil {
		if conn != nil {
			conn.Close()
		}
		return nil, err
	}
	if conn == nil {
		return nil, errors.New("拨号器未返回连接")
	}
	return conn, nil
}

func dialSystem(ctx context.Context, dest net.Destination, sockopt *SocketConfig) (net.Conn, error) {
	var src net.Address
	outbounds := session.OutboundsFromContext(ctx)
	var outboundName string
	var origTargetAddr net.Address
	if len(outbounds) > 0 {
		ob := outbounds[len(outbounds)-1]
		if sockopt == nil || len(sockopt.DialerProxy) == 0 {
			src = ob.Gateway
		}
		outboundName = ob.Name
		origTargetAddr = ob.OriginalTarget.Address
		if origTargetAddr == nil {
			origTargetAddr = ob.Target.Address
		}
	}
	if sockopt == nil {
		return dialSystemOnce(ctx, effectiveSystemDialer, src, dest, sockopt)
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if newDest, err := checkAddressPortStrategy(ctx, dest, sockopt); err == nil && newDest != nil {
		errors.LogInfo(ctx, "replace destination with "+newDest.String())
		dest = *newDest
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if sockopt.DomainStrategy.HasStrategy() && dest.Address.Family().IsDomain() {
		finalStrategy := sockopt.DomainStrategy
		if outboundName == "freedom" && dest.Network == net.Network_UDP && origTargetAddr != nil && src == nil {
			finalStrategy = finalStrategy.GetDynamicStrategy(origTargetAddr.Family())
		}
		ips, err := LookupForIPContext(ctx, dest.Address.Domain(), finalStrategy, src)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if err != nil {
			if sockopt.DomainStrategy.ForceIP() {
				errors.LogErrorInner(ctx, err, "failed to resolve ip for: ", dest.Address.Domain())
				return nil, err
			}
			errors.LogInfoInner(ctx, err, "failed to resolve ip for: ", dest.Address.Domain(), ", but continue due to USEIP* strategy")
		} else if sockopt.HappyEyeballs == nil || sockopt.HappyEyeballs.TryDelayMs == 0 || sockopt.HappyEyeballs.MaxConcurrentTry == 0 || len(ips) < 2 || len(sockopt.DialerProxy) > 0 || dest.Network != net.Network_TCP {
			dest.Address = net.IPAddress(ips[dice.Roll(len(ips))])
			errors.LogInfo(ctx, "replace destination with "+dest.String())
		} else {
			return TcpRaceDial(ctx, src, ips, dest.Port, sockopt, dest.Address.String())
		}
	}

	if len(sockopt.DialerProxy) > 0 {
		if obm == nil {
			return nil, errors.New("there is no outbound manager for dialerProxy")
		}
		h := obm.GetHandler(sockopt.DialerProxy)
		if h == nil {
			return nil, errors.New("there is no outbound handler for dialerProxy")
		}
		return redirect(ctx, dest, sockopt.DialerProxy, h), nil
	}

	return dialSystemOnce(ctx, effectiveSystemDialer, src, dest, sockopt)
}

func InitSystemDialer(dc dns.Client, om outbound.Manager) {
	dnsClient = dc
	obm = om
}
