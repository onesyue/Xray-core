package tun

import (
	"context"
	"fmt"
	"math"
	"net"
	"net/netip"
	"sync"

	"github.com/xtls/xray-core/common/errors"
)

// Validate checks portable TUN settings without probing or changing the host.
// Zero MTU and empty lists leave the corresponding settings unspecified.
func (c *Config) Validate() error {
	if c == nil {
		return fmt.Errorf("tun: missing config")
	}
	if c.MTU != 0 && (c.MTU < ipv4SmallestMTU || c.MTU > math.MaxUint16) {
		return fmt.Errorf("tun: invalid mtu")
	}
	for i, gateway := range c.Gateway {
		if _, err := netip.ParsePrefix(gateway); err != nil {
			return fmt.Errorf("tun: invalid gateway[%d]", i)
		}
	}
	for i, dns := range c.DNS {
		if _, err := netip.ParseAddr(dns); err != nil {
			return fmt.Errorf("tun: invalid dns[%d]", i)
		}
	}
	for i, route := range c.AutoSystemRoutingTable {
		if _, err := netip.ParsePrefix(route); err != nil {
			return fmt.Errorf("tun: invalid auto_system_routing_table[%d]", i)
		}
	}
	for i, option := range c.AutoSystemWfpBlockLeak {
		switch option {
		case "dns", "misconfigtun":
		default:
			return fmt.Errorf("tun: invalid auto_system_wfp_block_leak[%d]", i)
		}
	}
	return nil
}

// DiagnosticSummary omits interface names, addresses and routes.
func (c *Config) DiagnosticSummary() string {
	if c == nil {
		return "tun inbound config=nil"
	}
	return fmt.Sprintf("tun inbound mtu=%d gateways=%d dns=%d routes=%d dns_to_gateway=%t",
		c.MTU, len(c.Gateway), len(c.DNS), len(c.AutoSystemRoutingTable), c.AutoSystemDnsToGateway)
}

type InterfaceUpdater struct {
	sync.Mutex

	tunIndex  int
	fixedName string
	iface     *net.Interface
}

var updater *InterfaceUpdater

func (updater *InterfaceUpdater) Get() *net.Interface {
	updater.Lock()
	defer updater.Unlock()

	return updater.iface
}

func (updater *InterfaceUpdater) Update() {
	updater.Lock()
	defer updater.Unlock()

	got, err := findOutboundInterface(updater.tunIndex, updater.fixedName)
	if err != nil {
		errors.LogInfoInner(context.Background(), err, "[tun] failed to update interface")
		updater.iface = nil
		return
	}

	if got == nil {
		errors.LogInfo(context.Background(), "[tun] failed to update interface > got == nil")
		updater.iface = nil
		return
	}

	if updater.iface != nil && updater.iface.Index == got.Index && updater.iface.Name == got.Name {
		return
	}

	updater.iface = got
	errors.LogInfo(context.Background(), "[tun] update interface ", got.Name, " ", got.Index)
}
