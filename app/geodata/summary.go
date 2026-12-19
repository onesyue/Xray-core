package geodata

import (
	"net"

	commongeodata "github.com/xtls/xray-core/common/geodata"
	"google.golang.org/protobuf/proto"
)

// RuleSummary counts entries and rules, including malformed ones. A decoding
// failure discards all partial counts. No rule data is retained.
type RuleSummary struct {
	Decoded                      bool
	Entries, Rules               int
	InvalidEntries, InvalidRules int
}

// StructurallyValid requires a nonempty list, a code and rules for each entry,
// and well-shaped rules. It does not verify authenticity or compile matchers.
func (s RuleSummary) StructurallyValid() bool {
	return s.Decoded && s.Entries > 0 && s.Rules > 0 && s.InvalidEntries == 0 && s.InvalidRules == 0
}

// SummarizeGeoSite inspects a serialized GeoSiteList without loading it into a registry.
func SummarizeGeoSite(data []byte) RuleSummary {
	var list commongeodata.GeoSiteList
	if proto.Unmarshal(data, &list) != nil {
		return RuleSummary{}
	}
	s := RuleSummary{Decoded: true, Entries: len(list.Entry)}
	for _, entry := range list.Entry {
		if entry.Code == "" || len(entry.Domain) == 0 {
			s.InvalidEntries++
		}
		s.Rules += len(entry.Domain)
		for _, rule := range entry.Domain {
			if rule.Value == "" || rule.Type < commongeodata.Domain_Substr || rule.Type > commongeodata.Domain_Full {
				s.InvalidRules++
			}
		}
	}
	return s
}

// SummarizeGeoIP inspects a serialized GeoIPList without loading it into a registry.
func SummarizeGeoIP(data []byte) RuleSummary {
	var list commongeodata.GeoIPList
	if proto.Unmarshal(data, &list) != nil {
		return RuleSummary{}
	}
	s := RuleSummary{Decoded: true, Entries: len(list.Entry)}
	for _, entry := range list.Entry {
		if entry.Code == "" || len(entry.Cidr) == 0 {
			s.InvalidEntries++
		}
		s.Rules += len(entry.Cidr)
		for _, rule := range entry.Cidr {
			size := len(rule.Ip)
			if (size != net.IPv4len && size != net.IPv6len) || rule.Prefix > uint32(size*8) {
				s.InvalidRules++
			}
		}
	}
	return s
}
