package dispatcher

import (
	"context"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/dns"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/features/routing"
	routing_session "github.com/xtls/xray-core/features/routing/session"
	"github.com/xtls/xray-core/features/stats"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/pipe"
)

var errSniffingTimeout = errors.New("timeout on sniffing")

type cachedReader struct {
	sync.Mutex
	reader      buf.TimeoutReader // *pipe.Reader or *buf.TimeoutWrapperReader
	cache       buf.MultiBuffer
	cacheErr    error
	interrupted bool
}

func (r *cachedReader) Cache(b *buf.Buffer, deadline time.Duration) error {
	r.Lock()
	if r.interrupted || nilEndpoint(r.reader) {
		r.Unlock()
		return io.ErrClosedPipe
	}
	if err := r.cacheErr; err != nil {
		r.Unlock()
		return err
	}
	r.Unlock()

	// Interrupt must be able to unblock the read. Check ownership again
	// before publishing bytes returned concurrently with interruption.
	mb, err := r.reader.ReadMultiBufferTimeout(deadline)
	r.Lock()
	defer r.Unlock()
	if r.interrupted {
		buf.ReleaseMulti(mb)
		return io.ErrClosedPipe
	}
	if mb.IsEmpty() {
		buf.ReleaseMulti(mb)
		if err != nil {
			return err
		}
	} else {
		r.cache, _ = buf.MergeMulti(r.cache, mb)
		// A final read can return both data and EOF. Replay them together.
		r.cacheErr = err
	}
	b.Clear()
	rawBytes := b.Extend(min(r.cache.Len(), b.Cap()))
	n := r.cache.Copy(rawBytes)
	b.Resize(0, int32(n))
	return nil
}

func (r *cachedReader) readInternal() (buf.MultiBuffer, error) {
	r.Lock()
	defer r.Unlock()

	if r.interrupted || nilEndpoint(r.reader) {
		return nil, io.ErrClosedPipe
	}
	mb, err := r.cache, r.cacheErr
	r.cache, r.cacheErr = nil, nil
	return mb, err
}

func (r *cachedReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	if mb, err := r.readInternal(); mb != nil || err != nil {
		return mb, err
	}

	return r.reader.ReadMultiBuffer()
}

func (r *cachedReader) ReadMultiBufferTimeout(timeout time.Duration) (buf.MultiBuffer, error) {
	if mb, err := r.readInternal(); mb != nil || err != nil {
		return mb, err
	}

	return r.reader.ReadMultiBufferTimeout(timeout)
}

func (r *cachedReader) Interrupt() {
	r.Lock()
	if r.interrupted {
		r.Unlock()
		return
	}
	r.interrupted = true
	buf.ReleaseMulti(r.cache)
	r.cache, r.cacheErr = nil, nil
	r.Unlock()
	interruptReader(r.reader)
}

// DefaultDispatcher is a default implementation of Dispatcher.
type DefaultDispatcher struct {
	ohm    outbound.Manager
	router routing.Router
	policy policy.Manager
	stats  stats.Manager
	fdns   dns.FakeDNSEngine
	// Even generations accept dispatches. A restart must not revive a
	// request that was still sniffing or selecting a route during Close.
	generation atomic.Uint64
}

func init() {
	common.Must(common.RegisterConfig((*Config)(nil), func(ctx context.Context, config interface{}) (interface{}, error) {
		d := new(DefaultDispatcher)
		if err := core.RequireFeatures(ctx, func(om outbound.Manager, router routing.Router, pm policy.Manager, sm stats.Manager, dc dns.Client) error {
			core.OptionalFeatures(ctx, func(fdns dns.FakeDNSEngine) {
				d.fdns = fdns
			})
			return d.Init(config.(*Config), om, router, pm, sm)
		}); err != nil {
			return nil, err
		}
		return d, nil
	}))
}

// Init initializes DefaultDispatcher.
func (d *DefaultDispatcher) Init(config *Config, om outbound.Manager, router routing.Router, pm policy.Manager, sm stats.Manager) error {
	d.ohm = om
	d.router = router
	d.policy = pm
	d.stats = sm
	return nil
}

// Type implements common.HasType.
func (*DefaultDispatcher) Type() interface{} {
	return routing.DispatcherType()
}

// Start implements common.Runnable.
func (d *DefaultDispatcher) Start() error {
	if g := d.generation.Load(); g%2 != 0 {
		d.generation.CompareAndSwap(g, g+1)
	}
	return nil
}

// Close stops new admissions. Handlers retain ownership of links already
// handed off, so shutdown never waits for a blocking handler.
func (d *DefaultDispatcher) Close() error {
	if g := d.generation.Load(); g%2 == 0 {
		d.generation.CompareAndSwap(g, g+1)
	}
	return nil
}

func (d *DefaultDispatcher) getLink(ctx context.Context) (*transport.Link, *transport.Link) {
	opt := pipe.OptionsFromContext(ctx)
	uplinkReader, uplinkWriter := pipe.New(opt...)
	downlinkReader, downlinkWriter := pipe.New(opt...)

	inboundLink := &transport.Link{
		Reader: downlinkReader,
		Writer: uplinkWriter,
	}

	outboundLink := &transport.Link{
		Reader: uplinkReader,
		Writer: downlinkWriter,
	}

	sessionInbound := session.InboundFromContext(ctx)
	var user *protocol.MemoryUser
	if sessionInbound != nil {
		user = sessionInbound.User
	}

	if user != nil && len(user.Email) > 0 {
		p := d.policy.ForLevel(user.Level)
		if p.Stats.UserUplink {
			name := "user>>>" + user.Email + ">>>traffic>>>uplink"
			if c, _ := d.stats.GetOrRegisterCounter(name); c != nil {
				inboundLink.Writer = &SizeStatWriter{
					Counter: c,
					Writer:  inboundLink.Writer,
				}
			}
		}
		if sessionInbound.UserUplinkCounter != nil {
			inboundLink.Writer = &AccountingWriter{
				Counter: sessionInbound.UserUplinkCounter,
				Writer:  inboundLink.Writer,
			}
		}
		if p.Stats.UserDownlink {
			name := "user>>>" + user.Email + ">>>traffic>>>downlink"
			if c, _ := d.stats.GetOrRegisterCounter(name); c != nil {
				outboundLink.Writer = &SizeStatWriter{
					Counter: c,
					Writer:  outboundLink.Writer,
				}
			}
		}
		if sessionInbound.UserDownlinkCounter != nil {
			outboundLink.Writer = &AccountingWriter{
				Counter: sessionInbound.UserDownlinkCounter,
				Writer:  outboundLink.Writer,
			}
		}

		if p.Stats.UserOnline {
			trackOnlineIP(ctx, d.stats, user.Email, sessionInbound.Source.Address.String())
		}
	}

	return inboundLink, outboundLink
}

func validLink(link *transport.Link) bool {
	return link != nil && !nilEndpoint(link.Reader) && !nilEndpoint(link.Writer)
}

func WrapLink(ctx context.Context, policyManager policy.Manager, statsManager stats.Manager, link *transport.Link) *transport.Link {
	if !validLink(link) {
		return nil
	}
	sessionInbound := session.InboundFromContext(ctx)
	var user *protocol.MemoryUser
	if sessionInbound != nil {
		user = sessionInbound.User
	}

	timeoutReader := &buf.TimeoutWrapperReader{Reader: link.Reader}
	link.Reader = timeoutReader

	if user != nil && len(user.Email) > 0 {
		p := policyManager.ForLevel(user.Level)
		if p.Stats.UserUplink {
			name := "user>>>" + user.Email + ">>>traffic>>>uplink"
			if c, _ := statsManager.GetOrRegisterCounter(name); c != nil {
				timeoutReader.Counter = c
			}
		}
		if sessionInbound.UserUplinkCounter != nil {
			link.Reader = &AccountingReader{
				Counter: sessionInbound.UserUplinkCounter,
				Reader:  timeoutReader,
			}
		}
		if p.Stats.UserDownlink {
			name := "user>>>" + user.Email + ">>>traffic>>>downlink"
			if c, _ := statsManager.GetOrRegisterCounter(name); c != nil {
				link.Writer = &SizeStatWriter{
					Counter: c,
					Writer:  link.Writer,
				}
			}
		}
		if sessionInbound.UserDownlinkCounter != nil {
			link.Writer = &AccountingWriter{
				Counter: sessionInbound.UserDownlinkCounter,
				Writer:  link.Writer,
			}
		}
		if p.Stats.UserOnline {
			trackOnlineIP(ctx, statsManager, user.Email, sessionInbound.Source.Address.String())
		}
	}

	return link
}

func trackOnlineIP(ctx context.Context, sm stats.Manager, email, ip string) {
	name := "user>>>" + email + ">>>online"
	if om, _ := sm.GetOrRegisterOnlineMap(name); om != nil {
		om.AddIP(ip)
		context.AfterFunc(ctx, func() { om.RemoveIP(ip) })
	}
}

func (d *DefaultDispatcher) shouldOverride(ctx context.Context, result SniffResult, request session.SniffingRequest, destination net.Destination) bool {
	domain := result.Domain()
	if domain == "" {
		return false
	}
	if request.ExcludeForDomain != nil && request.ExcludeForDomain.MatchAny(strings.ToLower(domain)) {
		return false
	}
	if request.ExcludeForIP != nil && destination.Address.Family().IsIP() && request.ExcludeForIP.Match(destination.Address.IP()) {
		return false
	}
	protocolString := result.Protocol()
	if resComp, ok := result.(SnifferResultComposite); ok {
		protocolString = resComp.ProtocolForDomainResult()
	}
	for _, p := range request.OverrideDestinationForProtocol {
		if strings.HasPrefix(protocolString, p) || strings.HasPrefix(p, protocolString) {
			return true
		}
		if fkr0, ok := d.fdns.(dns.FakeDNSEngineRev0); ok && protocolString != "bittorrent" && p == "fakedns" &&
			fkr0.IsIPInIPPool(destination.Address) {
			errors.LogInfo(ctx, "Using sniffer ", protocolString, " since the fake DNS missed")
			return true
		}
		if resultSubset, ok := result.(SnifferIsProtoSubsetOf); ok {
			if resultSubset.IsProtoSubsetOf(p) {
				return true
			}
		}
	}

	return false
}

func rejectDispatch() error {
	if c := diagnostics.Load(); c != nil {
		c.dispatchRejected.Add(1)
	}
	return io.ErrClosedPipe
}

func dispatchContext(ctx context.Context, destination net.Destination) context.Context {
	outbounds := session.OutboundsFromContext(ctx)
	if len(outbounds) == 0 || outbounds[len(outbounds)-1] == nil {
		outbounds = []*session.Outbound{{}}
		ctx = session.ContextWithOutbounds(ctx, outbounds)
	}
	ob := outbounds[len(outbounds)-1]
	ob.OriginalTarget = destination
	ob.Target = destination
	content := session.ContentFromContext(ctx)
	if content == nil {
		content = new(session.Content)
		ctx = session.ContextWithContent(ctx, content)
	}

	return ctx
}

// Dispatch implements routing.Dispatcher.
func (d *DefaultDispatcher) Dispatch(ctx context.Context, destination net.Destination) (*transport.Link, error) {
	if !destination.IsValid() {
		panic("Dispatcher: Invalid destination.")
	}
	generation := d.generation.Load()
	if generation%2 != 0 || d.ohm == nil {
		return nil, rejectDispatch()
	}
	ctx = dispatchContext(ctx, destination)
	inbound, outbound := d.getLink(ctx)
	go d.dispatch(ctx, outbound, destination, generation)
	return inbound, nil
}

// DispatchLink implements routing.Dispatcher.
func (d *DefaultDispatcher) DispatchLink(ctx context.Context, destination net.Destination, outbound *transport.Link) error {
	if !destination.IsValid() {
		return errors.New("Dispatcher: Invalid destination.")
	}
	generation := d.generation.Load()
	if generation%2 != 0 || d.ohm == nil || !validLink(outbound) {
		return rejectDispatch()
	}
	ctx = dispatchContext(ctx, destination)
	// A caller may interrupt either original endpoint during dispatch. Keep
	// all wrapper and handler assignments private to this dispatch.
	link := *outbound
	WrapLink(ctx, d.policy, d.stats, &link)
	d.dispatch(ctx, &link, destination, generation)
	return nil
}

func (d *DefaultDispatcher) dispatch(ctx context.Context, outbound *transport.Link, destination net.Destination, generation uint64) {
	content := session.ContentFromContext(ctx)
	sniffingRequest := content.SniffingRequest
	if sniffingRequest.Enabled {
		outbounds := session.OutboundsFromContext(ctx)
		ob := outbounds[len(outbounds)-1]
		cReader := &cachedReader{
			reader: outbound.Reader.(buf.TimeoutReader),
		}
		outbound.Reader = cReader
		result, err := sniffer(ctx, cReader, sniffingRequest.MetadataOnly, destination.Network)
		if c := diagnostics.Load(); c != nil {
			if err == nil {
				c.sniffMatches.Add(1)
			} else {
				c.sniffFallbacks.Add(1)
			}
		}
		if err == nil {
			content.Protocol = result.Protocol()
		}
		if err == nil && d.shouldOverride(ctx, result, sniffingRequest, destination) {
			domain := result.Domain()
			errors.LogInfo(ctx, "sniffed domain: ", domain)
			destination.Address = net.ParseAddress(domain)
			protocol := result.Protocol()
			if resComp, ok := result.(SnifferResultComposite); ok {
				protocol = resComp.ProtocolForDomainResult()
			}
			isFakeIP := false
			if fkr0, ok := d.fdns.(dns.FakeDNSEngineRev0); ok && fkr0.IsIPInIPPool(ob.Target.Address) {
				isFakeIP = true
			}
			if sniffingRequest.RouteOnly && protocol != "fakedns" && protocol != "fakedns+others" && !isFakeIP {
				ob.RouteTarget = destination
			} else {
				ob.Target = destination
			}
		}
	}
	d.routedDispatch(ctx, outbound, destination, generation)
}

func sniffer(ctx context.Context, cReader *cachedReader, metadataOnly bool, network net.Network) (SniffResult, error) {
	payload := buf.NewWithSize(32767)
	defer payload.Release()

	sniffer := NewSniffer(ctx)

	metaresult, metadataErr := sniffer.SniffMetadata(ctx)

	if metadataOnly {
		return metaresult, metadataErr
	}

	contentResult, contentErr := func() (SniffResult, error) {
		cacheDeadline := 200 * time.Millisecond
		totalAttempt := 0
		for {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			default:
				cachingStartingTimeStamp := time.Now()
				err := cReader.Cache(payload, cacheDeadline)
				if err != nil {
					return nil, err
				}
				cachingTimeElapsed := time.Since(cachingStartingTimeStamp)
				cacheDeadline -= cachingTimeElapsed

				if !payload.IsEmpty() {
					result, err := sniffer.sniff(ctx, payload.Bytes(), network)
					switch err {
					case common.ErrNoClue: // No Clue: protocol not matches, and sniffer cannot determine whether there will be a match or not
						totalAttempt++
					case protocol.ErrProtoNeedMoreData: // Protocol Need More Data: protocol matches, but need more data to complete sniffing
						// in this case, do not add totalAttempt(allow to read until timeout)
					default:
						return result, err
					}
				} else {
					totalAttempt++
				}
				if totalAttempt >= 2 || cacheDeadline <= 0 {
					return nil, errSniffingTimeout
				}
			}
		}
	}()
	if contentErr != nil && metadataErr == nil {
		if c := diagnostics.Load(); c != nil {
			c.metadataFallbacks.Add(1)
		}
		return metaresult, nil
	}
	if contentErr == nil && metadataErr == nil {
		return CompositeResult(metaresult, contentResult), nil
	}
	return contentResult, contentErr
}

func closeUnrouted(link *transport.Link) {
	common.Close(link.Writer)
	interruptReader(link.Reader)
}

func missingRoute(link *transport.Link) {
	if c := diagnostics.Load(); c != nil {
		c.routeMissing.Add(1)
	}
	closeUnrouted(link)
}

func (d *DefaultDispatcher) routedDispatch(ctx context.Context, link *transport.Link, destination net.Destination, generation uint64) {
	if d.generation.Load() != generation {
		rejectDispatch()
		closeUnrouted(link)
		return
	}
	outbounds := session.OutboundsFromContext(ctx)
	ob := outbounds[len(outbounds)-1]

	var handler outbound.Handler

	routingLink := routing_session.AsRoutingContext(ctx)
	inTag := routingLink.GetInboundTag()
	isPickRoute := 0
	if forcedOutboundTag := session.GetForcedOutboundTagFromContext(ctx); forcedOutboundTag != "" {
		ctx = session.SetForcedOutboundTagToContext(ctx, "")
		if h := d.ohm.GetHandler(forcedOutboundTag); h != nil {
			isPickRoute = 1
			errors.LogInfo(ctx, "taking platform initialized detour [", forcedOutboundTag, "] for [", destination, "]")
			handler = h
		} else {
			errors.LogError(ctx, "non existing tag for platform initialized detour: ", forcedOutboundTag)
			missingRoute(link)
			return
		}
	} else if d.router != nil {
		if route, err := d.router.PickRoute(routingLink); err == nil {
			if route == nil {
				missingRoute(link)
				return
			}
			outTag := route.GetOutboundTag()
			if h := d.ohm.GetHandler(outTag); h != nil {
				isPickRoute = 2
				if route.GetRuleTag() == "" {
					errors.LogInfo(ctx, "taking detour [", outTag, "] for [", destination, "]")
				} else {
					errors.LogInfo(ctx, "Hit route rule: [", route.GetRuleTag(), "] so taking detour [", outTag, "] for [", destination, "]")
				}
				handler = h
			} else {
				errors.LogWarning(ctx, "non existing outTag: ", outTag)
				missingRoute(link)
				return // DO NOT CHANGE: the traffic shouldn't be processed by default outbound if the specified outbound tag doesn't exist (yet), e.g., VLESS Reverse Proxy
			}
		} else {
			if err != common.ErrNoClue {
				errors.LogErrorInner(ctx, err, "failed to pick route for ", destination)
			}
			errors.LogInfo(ctx, "default route for ", destination)
		}
	}

	if handler == nil {
		handler = d.ohm.GetDefaultHandler()
	}

	if handler == nil {
		errors.LogInfo(ctx, "default outbound handler not exist")
		missingRoute(link)
		return
	}

	ob.Tag = handler.Tag()
	if accessMessage := log.AccessMessageFromContext(ctx); accessMessage != nil {
		if tag := handler.Tag(); tag != "" {
			if inTag == "" {
				accessMessage.Detour = tag
			} else if isPickRoute == 1 {
				accessMessage.Detour = inTag + " ==> " + tag
			} else if isPickRoute == 2 {
				accessMessage.Detour = inTag + " -> " + tag
			} else {
				accessMessage.Detour = inTag + " >> " + tag
			}
		}
		log.Record(accessMessage)
	}

	// Route selection and access logging may block across a shutdown.
	// This final check commits the handoff without locking across I/O.
	if d.generation.Load() != generation {
		rejectDispatch()
		closeUnrouted(link)
		return
	}
	if c := diagnostics.Load(); c != nil {
		switch isPickRoute {
		case 1:
			c.routeForced.Add(1)
		case 2:
			c.routeRule.Add(1)
		default:
			c.routeDefault.Add(1)
		}
	}
	handler.Dispatch(ctx, link)
}
