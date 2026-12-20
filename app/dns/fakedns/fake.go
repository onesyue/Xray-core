package fakedns

import (
	"context"
	"math"
	"net/netip"
	"sync"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/cache"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/dns"
)

// Xray represents IPv4-mapped addresses as IPv4. A native IPv6 pool
// spanning this block must skip it both when counting and allocating IPs.
var (
	mappedStart = netip.MustParseAddr("::ffff:0:0")
	afterMapped = netip.MustParseAddr("::ffff:ffff:ffff").Next()
)

type Holder struct {
	mu         sync.Mutex
	domainToIP cache.Lru
	ipRange    netip.Prefix
	next       netip.Addr
	capacity   int

	config *FakeDnsPool
}

func (fkdns *Holder) IsIPInIPPool(ip net.Address) bool {
	if ip == nil || !ip.Family().IsIP() {
		return false
	}
	addr, ok := netip.AddrFromSlice(ip.IP())
	fkdns.mu.Lock()
	defer fkdns.mu.Unlock()
	return ok && fkdns.ipRange.Contains(addr.Unmap())
}

func (*Holder) Type() interface{} {
	return (*dns.FakeDNSEngine)(nil)
}

func (fkdns *Holder) Start() error {
	conf := fkdns.config
	if conf == nil || conf.IpPool == "" || conf.LruSize <= 0 || conf.LruSize > math.MaxInt {
		return errors.New("invalid fakeDNS setting")
	}
	return fkdns.initialize(conf.IpPool, int(conf.LruSize))
}

func (fkdns *Holder) Close() error {
	// nothing to do for now, just wait GC
	return nil
}

func NewFakeDNSHolder() (*Holder, error) {
	h := &Holder{config: &FakeDnsPool{IpPool: dns.FakeIPv4Pool, LruSize: 65535}}
	if err := h.Start(); err != nil {
		return nil, err
	}
	return h, nil
}

func NewFakeDNSHolderConfigOnly(conf *FakeDnsPool) (*Holder, error) {
	return &Holder{config: conf}, nil
}

func (fkdns *Holder) initialize(ipPoolCidr string, lruSize int) error {
	fkdns.mu.Lock()
	defer fkdns.mu.Unlock()
	if lruSize <= 0 {
		return errors.New("invalid FakeDNS cache capacity")
	}
	if fkdns.ipRange.IsValid() {
		return nil
	}
	prefix, err := netip.ParsePrefix(ipPoolCidr)
	if err != nil {
		return errors.New("Unable to parse CIDR for Fake DNS IP assignment").Base(err)
	}
	prefix = prefix.Masked()
	if prefix.Addr().Is4In6() {
		prefix = netip.PrefixFrom(prefix.Addr().Unmap(), prefix.Bits()-96)
	}

	hostBits := prefix.Addr().BitLen() - prefix.Bits()
	offset := uint64(time.Now().UnixMilli())
	if hostBits < 64 {
		size := uint64(1) << hostBits
		offset %= size
		if prefix.Contains(mappedStart) {
			size -= 1 << 32
		}
		// Allocation precedes eviction, so at least one address must be free.
		if uint64(lruSize) >= size {
			return errors.New("FakeDNS cache needs a spare address in the pool")
		}
	}

	// Seed once so a burst of misses does not repeatedly probe the same IPs.
	first := prefix.Addr().AsSlice()
	addOffset(first, offset)
	fkdns.next, _ = netip.AddrFromSlice(first)
	fkdns.ipRange = prefix
	fkdns.capacity = lruSize
	fkdns.domainToIP = cache.NewLru(lruSize)
	return nil
}

// GetFakeIPForDomain checks and generates a fake IP for a domain name.
func (fkdns *Holder) GetFakeIPForDomain(domain string) []net.Address {
	return fkdns.GetFakeIPForDomain3(domain, true, true)
}

func (fkdns *Holder) GetFakeIPForDomain3(domain string, ipv4, ipv6 bool) []net.Address {
	fkdns.mu.Lock()
	defer fkdns.mu.Unlock()
	base := fkdns.ipRange.Addr()
	if domain == "" || !base.IsValid() || (base.Is4() && !ipv4) || (base.Is6() && !ipv6) {
		return nil
	}
	if v, ok := fkdns.domainToIP.Get(domain); ok {
		return []net.Address{v.(net.Address)}
	}

	// At most capacity distinct addresses can be occupied. Probes must not
	// promote their owners in the LRU, even when the cursor wraps.
	for range uint64(fkdns.capacity) + 1 {
		if fkdns.next.Is4In6() {
			fkdns.next = afterMapped
		}
		if !fkdns.ipRange.Contains(fkdns.next) {
			fkdns.next = base
		}
		ip := net.IPAddress(fkdns.next.AsSlice())
		fkdns.next = fkdns.next.Next()
		if _, ok := fkdns.domainToIP.PeekKeyFromValue(ip); !ok {
			fkdns.domainToIP.Put(domain, ip)
			return []net.Address{ip}
		}
	}
	return nil
}

func addOffset(ip net.IP, offset uint64) {
	for i := len(ip) - 1; i >= 0 && offset != 0; i-- {
		sum := uint16(ip[i]) + uint16(byte(offset))
		ip[i] = byte(sum)
		offset = (offset >> 8) + uint64(sum>>8)
	}
}

// GetDomainFromFakeDNS checks if an IP is a fake IP and have corresponding domain name
func (fkdns *Holder) GetDomainFromFakeDNS(ip net.Address) string {
	if !fkdns.IsIPInIPPool(ip) {
		return ""
	}
	if k, ok := fkdns.domainToIP.GetKeyFromValue(ip); ok {
		return k.(string)
	}
	errors.LogInfo(context.Background(), "A fake ip request to ", ip, ", however there is no matching domain name in fake DNS")
	return ""
}

type HolderMulti struct {
	mu      sync.RWMutex
	holders []*Holder
	config  *FakeDnsPoolMulti
}

func (h *HolderMulti) IsIPInIPPool(ip net.Address) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for _, v := range h.holders {
		if v.IsIPInIPPool(ip) {
			return true
		}
	}
	return false
}

func (h *HolderMulti) GetFakeIPForDomain3(domain string, ipv4, ipv6 bool) []net.Address {
	h.mu.Lock()
	defer h.mu.Unlock()
	var ret []net.Address
	for _, v := range h.holders {
		ret = append(ret, v.GetFakeIPForDomain3(domain, ipv4, ipv6)...)
	}
	return ret
}

func (h *HolderMulti) GetFakeIPForDomain(domain string) []net.Address {
	return h.GetFakeIPForDomain3(domain, true, true)
}

func (h *HolderMulti) GetDomainFromFakeDNS(ip net.Address) string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for _, v := range h.holders {
		if domain := v.GetDomainFromFakeDNS(ip); domain != "" {
			return domain
		}
	}
	return ""
}

func (h *HolderMulti) Type() interface{} {
	return (*dns.FakeDNSEngine)(nil)
}

func (h *HolderMulti) Start() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.holders) != 0 {
		return nil
	}
	pools := h.config.GetPools()
	if len(pools) == 0 {
		return errors.New("missing FakeDNS pools")
	}
	// Publish the full set only after every IP has an unambiguous owner.
	holders := make([]*Holder, 0, len(pools))
	for _, pool := range pools {
		v := &Holder{config: pool}
		if err := v.Start(); err != nil {
			return errors.New("Cannot start all fake dns pools").Base(err)
		}
		for _, existing := range holders {
			if v.ipRange.Overlaps(existing.ipRange) {
				return errors.New("overlapping FakeDNS pools")
			}
		}
		holders = append(holders, v)
	}
	h.holders = holders
	return nil
}

func (h *HolderMulti) Close() error {
	h.mu.RLock()
	defer h.mu.RUnlock()
	var errs []error
	for _, v := range h.holders {
		errs = append(errs, v.Close())
	}
	return errors.Combine(errs...)
}

func NewFakeDNSHolderMulti(conf *FakeDnsPoolMulti) (*HolderMulti, error) {
	return &HolderMulti{config: conf}, nil
}

func init() {
	common.Must(common.RegisterConfig((*FakeDnsPool)(nil), func(ctx context.Context, config interface{}) (interface{}, error) {
		var f *Holder
		var err error
		if f, err = NewFakeDNSHolderConfigOnly(config.(*FakeDnsPool)); err != nil {
			return nil, err
		}
		return f, nil
	}))

	common.Must(common.RegisterConfig((*FakeDnsPoolMulti)(nil), func(ctx context.Context, config interface{}) (interface{}, error) {
		var f *HolderMulti
		var err error
		if f, err = NewFakeDNSHolderMulti(config.(*FakeDnsPoolMulti)); err != nil {
			return nil, err
		}
		return f, nil
	}))
}
