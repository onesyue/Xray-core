package loopback

import (
	"fmt"
	"net/netip"

	"github.com/xtls/xray-core/common/geodata"
)

// Validate checks enabled sniffing settings without loading external geodata.
func (c *Config) Validate() error {
	if c == nil {
		return fmt.Errorf("loopback: missing config")
	}
	s := c.Sniffing
	if !s.GetEnabled() {
		return nil
	}
	for i, d := range s.DomainsExcluded {
		switch v := d.GetValue().(type) {
		case *geodata.DomainRule_Custom:
			if v != nil && v.Custom != nil {
				continue
			}
		case *geodata.DomainRule_Geosite:
			if v != nil && v.Geosite != nil {
				continue
			}
		}
		return fmt.Errorf("loopback: invalid sniffing.domains_excluded[%d]", i)
	}
	for i, ip := range s.IpsExcluded {
		switch v := ip.GetValue().(type) {
		case *geodata.IPRule_Custom:
			if v != nil {
				cidr := v.Custom.GetCidr()
				if addr, ok := netip.AddrFromSlice(cidr.GetIp()); ok && cidr.Prefix <= uint32(addr.BitLen()) {
					continue
				}
			}
		case *geodata.IPRule_Geoip:
			if v != nil && v.Geoip != nil {
				continue
			}
		}
		return fmt.Errorf("loopback: invalid sniffing.ips_excluded[%d]", i)
	}
	return nil
}
