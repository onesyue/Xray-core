package conf

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/xtls/xray-core/app/dns/fakedns"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/dns"
)

type FakeDNSPoolElementConfig struct {
	IPPool  string `json:"ipPool"`
	LRUSize int64  `json:"poolSize"`
}

type FakeDNSConfig struct {
	pool  *FakeDNSPoolElementConfig
	pools []*FakeDNSPoolElementConfig
}

// MarshalJSON implements encoding/json.Marshaler.MarshalJSON
func (f *FakeDNSConfig) MarshalJSON() ([]byte, error) {
	if (f.pool != nil) != (f.pools != nil) {
		if f.pool != nil {
			return json.Marshal(f.pool)
		} else if f.pools != nil {
			return json.Marshal(f.pools)
		}
	}
	return nil, errors.New("unexpected config state")
}

// UnmarshalJSON implements encoding/json.Unmarshaler.UnmarshalJSON
func (f *FakeDNSConfig) UnmarshalJSON(data []byte) error {
	var pool FakeDNSPoolElementConfig
	var pools []*FakeDNSPoolElementConfig
	switch {
	case json.Unmarshal(data, &pool) == nil:
		*f = FakeDNSConfig{pool: &pool}
	case json.Unmarshal(data, &pools) == nil:
		*f = FakeDNSConfig{pools: pools}
	default:
		return errors.New("虚拟域名系统配置格式无效")
	}
	return nil
}

func (f *FakeDNSConfig) poolList() []*FakeDNSPoolElementConfig {
	if f == nil {
		return nil
	}
	if f.pool != nil {
		return []*FakeDNSPoolElementConfig{f.pool}
	}
	return f.pools
}

// validate returns the address width without retaining the parsed network.
func (p *FakeDNSPoolElementConfig) validate() (int, error) {
	if p == nil || strings.TrimSpace(p.IPPool) == "" {
		return 0, errors.New("地址池不能为空")
	}
	_, network, err := net.ParseCIDR(p.IPPool)
	if err != nil {
		return 0, errors.New("地址池网段格式无效")
	}
	prefix, bits := network.Mask.Size()
	// The allocator needs a spare address. Large IPv6 pools exceed int64.
	if hostBits := bits - prefix; p.LRUSize <= 0 || (hostBits < 63 && p.LRUSize >= 1<<hostBits) {
		return 0, errors.New("地址池容量必须大于零且小于网段地址数")
	}
	return bits, nil
}

// FakeDNSDiagnosticSummary counts valid pools by address family and invalid entries separately.
type FakeDNSDiagnosticSummary struct {
	PoolCount        int `json:"poolCount"`
	IPv4PoolCount    int `json:"ipv4PoolCount"`
	IPv6PoolCount    int `json:"ipv6PoolCount"`
	InvalidPoolCount int `json:"invalidPoolCount"`
}

// DiagnosticSummary inspects configured pools without installing defaults.
func (f *FakeDNSConfig) DiagnosticSummary() FakeDNSDiagnosticSummary {
	pools := f.poolList()
	summary := FakeDNSDiagnosticSummary{PoolCount: len(pools)}
	for _, pool := range pools {
		bits, err := pool.validate()
		switch {
		case err != nil:
			summary.InvalidPoolCount++
		case bits == 32:
			summary.IPv4PoolCount++
		default:
			summary.IPv6PoolCount++
		}
	}
	return summary
}

func (f *FakeDNSConfig) Build() (*fakedns.FakeDnsPoolMulti, error) {
	pools := f.poolList()
	if len(pools) == 0 {
		return nil, errors.New("至少需要一个虚拟地址池")
	}
	config := &fakedns.FakeDnsPoolMulti{}
	for i, pool := range pools {
		if _, err := pool.validate(); err != nil {
			return nil, errors.New("虚拟地址池索引 ", i, " 的配置无效").Base(err)
		}
		config.Pools = append(config.Pools, &fakedns.FakeDnsPool{IpPool: pool.IPPool, LruSize: pool.LRUSize})
	}
	return config, nil
}

type FakeDNSPostProcessingStage struct{}

func (FakeDNSPostProcessingStage) Process(config *Config) error {
	fakeDNSInUse := false
	isIPv4Enable, isIPv6Enable := true, true

	if config.DNSConfig != nil {
		for _, v := range config.DNSConfig.Servers {
			if v == nil || v.Address == nil || v.Address.Address == nil {
				continue // DNSConfig.Build reports the invalid server with its index.
			}
			if v.Address.Family().IsDomain() && strings.EqualFold(v.Address.Domain(), "fakedns") {
				fakeDNSInUse = true
			}
		}

		switch strings.ToLower(config.DNSConfig.QueryStrategy) {
		case "useip4", "useipv4", "use_ip4", "use_ipv4", "use_ip_v4", "use-ip4", "use-ipv4", "use-ip-v4":
			isIPv4Enable, isIPv6Enable = true, false
		case "useip6", "useipv6", "use_ip6", "use_ipv6", "use_ip_v6", "use-ip6", "use-ipv6", "use-ip-v6":
			isIPv4Enable, isIPv6Enable = false, true
		}
	}

	if fakeDNSInUse {
		// Add a Fake DNS Config if there is none
		if config.FakeDNS == nil {
			config.FakeDNS = &FakeDNSConfig{}
			switch {
			case isIPv4Enable && isIPv6Enable:
				config.FakeDNS.pools = []*FakeDNSPoolElementConfig{
					{
						IPPool:  dns.FakeIPv4Pool,
						LRUSize: 32768,
					},
					{
						IPPool:  dns.FakeIPv6Pool,
						LRUSize: 32768,
					},
				}
			case !isIPv4Enable && isIPv6Enable:
				config.FakeDNS.pool = &FakeDNSPoolElementConfig{
					IPPool:  dns.FakeIPv6Pool,
					LRUSize: 65535,
				}
			case isIPv4Enable && !isIPv6Enable:
				config.FakeDNS.pool = &FakeDNSPoolElementConfig{
					IPPool:  dns.FakeIPv4Pool,
					LRUSize: 65535,
				}
			}
		}

		// Check if there is a Inbound with necessary sniffer on
		for _, v := range config.InboundConfigs {
			if v.SniffingConfig != nil && v.SniffingConfig.Enabled {
				for _, d := range v.SniffingConfig.DestOverride {
					if strings.EqualFold(d, "fakedns") || strings.EqualFold(d, "fakedns+others") {
						return nil
					}
				}
			}
		}
		errors.LogWarning(context.Background(), "Defined FakeDNS but haven't enabled FakeDNS destOverride at any inbound.")
	}

	return nil
}
