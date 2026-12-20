package fakedns

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/cache"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/dns"
)

type Holder struct {
	domainToIP cache.Lru
	ipRange    *net.IPNet
	mu         sync.Mutex
	capacity   int
	entries    int

	config *FakeDnsPool
}

func (fkdns *Holder) IsIPInIPPool(ip net.Address) bool {
	fkdns.mu.Lock()
	defer fkdns.mu.Unlock()
	return fkdns.containsLocked(ip)
}

func (fkdns *Holder) containsLocked(ip net.Address) bool {
	return fkdns.ipRange != nil && ip != nil && ip.Family().IsIP() && fkdns.ipRange.Contains(ip.IP())
}

func (*Holder) Type() interface{} {
	return (*dns.FakeDNSEngine)(nil)
}

func (fkdns *Holder) Start() error {
	if fkdns.config == nil {
		return errors.New("invalid fakeDNS setting")
	}
	return fkdns.initialize(fkdns.config.IpPool, fkdns.config.LruSize)
}

func (fkdns *Holder) Close() error {
	// nothing to do for now, just wait GC
	return nil
}

func NewFakeDNSHolder() (*Holder, error) {
	var fkdns *Holder
	var err error

	if fkdns, err = NewFakeDNSHolderConfigOnly(nil); err != nil {
		return nil, errors.New("Unable to create Fake Dns Engine").Base(err)
	}
	err = fkdns.initialize(dns.FakeIPv4Pool, 65535)
	if err != nil {
		return nil, err
	}
	return fkdns, nil
}

func NewFakeDNSHolderConfigOnly(conf *FakeDnsPool) (*Holder, error) {
	return &Holder{config: conf}, nil
}

func (fkdns *Holder) initialize(ipPoolCidr string, lruSize int64) error {
	_, ipRange, err := net.ParseCIDR(ipPoolCidr)
	if err != nil {
		return errors.New("Unable to parse CIDR for Fake DNS IP assignment").Base(err)
	}

	// Keep one free address for allocation before LRU eviction.
	ones, bits := ipRange.Mask.Size()
	rooms := bits - ones
	if lruSize <= 0 || lruSize > math.MaxInt || (rooms < 63 && lruSize >= 1<<rooms) {
		return errors.New("invalid LRU size for Fake DNS subnet")
	}
	fkdns.mu.Lock()
	defer fkdns.mu.Unlock()
	fkdns.capacity = int(lruSize)
	fkdns.entries = 0
	fkdns.domainToIP = cache.NewLru(fkdns.capacity)
	fkdns.ipRange = ipRange
	return nil
}

// GetFakeIPForDomain checks and generates a fake IP for a domain name.
func (fkdns *Holder) GetFakeIPForDomain(domain string) []net.Address {
	return fkdns.GetFakeIPForDomain3(domain, true, true)
}

func (fkdns *Holder) GetFakeIPForDomain3(domain string, ipv4, ipv6 bool) []net.Address {
	fkdns.mu.Lock()
	defer fkdns.mu.Unlock()
	if fkdns.ipRange == nil {
		return nil
	}
	isIPv6 := fkdns.ipRange.IP.To4() == nil
	if (isIPv6 && !ipv6) || (!isIPv6 && !ipv4) {
		return []net.Address{}
	}
	if v, ok := fkdns.domainToIP.Get(domain); ok {
		return []net.Address{v.(net.Address)}
	}
	currentTimeMillis := uint64(time.Now().UnixMilli())
	ones, bits := fkdns.ipRange.Mask.Size()
	rooms := bits - ones
	if rooms < 64 {
		currentTimeMillis %= (uint64(1) << rooms)
	}
	// Keep the address width even for pools with leading zero octets.
	candidate := append(net.IP(nil), fkdns.ipRange.IP...)
	addOffset(candidate, currentTimeMillis)
	// At most entries candidates can be occupied, including across wrap.
	for remaining := fkdns.entries; remaining >= 0; remaining-- {
		ip := net.IPAddress(candidate)
		if _, ok := fkdns.domainToIP.PeekKeyFromValue(ip); !ok {
			fkdns.domainToIP.Put(domain, ip)
			if fkdns.entries < fkdns.capacity {
				fkdns.entries++
			}
			return []net.Address{ip}
		}
		addOffset(candidate, 1)
		if !fkdns.ipRange.Contains(candidate) {
			copy(candidate, fkdns.ipRange.IP)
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
	fkdns.mu.Lock()
	defer fkdns.mu.Unlock()
	if !fkdns.containsLocked(ip) {
		return ""
	}
	if k, ok := fkdns.domainToIP.GetKeyFromValue(ip); ok {
		return k.(string)
	}
	errors.LogInfo(context.Background(), "A fake ip request to ", ip, ", however there is no matching domain name in fake DNS")
	return ""
}

type HolderMulti struct {
	holders []*Holder

	config *FakeDnsPoolMulti
}

func (h *HolderMulti) IsIPInIPPool(ip net.Address) bool {
	if ip == nil || ip.Family().IsDomain() {
		return false
	}
	for _, v := range h.holders {
		if v.IsIPInIPPool(ip) {
			return true
		}
	}
	return false
}

func (h *HolderMulti) GetFakeIPForDomain3(domain string, ipv4, ipv6 bool) []net.Address {
	var ret []net.Address
	for _, v := range h.holders {
		ret = append(ret, v.GetFakeIPForDomain3(domain, ipv4, ipv6)...)
	}
	return ret
}

func (h *HolderMulti) GetFakeIPForDomain(domain string) []net.Address {
	var ret []net.Address
	for _, v := range h.holders {
		ret = append(ret, v.GetFakeIPForDomain(domain)...)
	}
	return ret
}

func (h *HolderMulti) GetDomainFromFakeDNS(ip net.Address) string {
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
	for _, v := range h.holders {
		if err := v.Start(); err != nil {
			return errors.New("Cannot start all fake dns pools").Base(err)
		}
	}
	return nil
}

func (h *HolderMulti) Close() error {
	var errs []error
	for _, v := range h.holders {
		errs = append(errs, v.Close())
	}
	return errors.Combine(errs...)
}

func (h *HolderMulti) createHolderGroups() error {
	if len(h.config.GetPools()) == 0 {
		return errors.New("empty fakeDNS pool list")
	}
	for _, v := range h.config.Pools {
		if v == nil {
			return errors.New("missing fakeDNS pool")
		}
		holder, err := NewFakeDNSHolderConfigOnly(v)
		if err != nil {
			return err
		}
		h.holders = append(h.holders, holder)
	}
	return nil
}

func NewFakeDNSHolderMulti(conf *FakeDnsPoolMulti) (*HolderMulti, error) {
	holderMulti := &HolderMulti{config: conf}
	if err := holderMulti.createHolderGroups(); err != nil {
		return nil, err
	}
	return holderMulti, nil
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
