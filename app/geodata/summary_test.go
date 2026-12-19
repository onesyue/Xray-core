package geodata

import (
	"bytes"
	"testing"

	geo "github.com/xtls/xray-core/common/geodata"
	"google.golang.org/protobuf/proto"
)

func TestRuleSummary(t *testing.T) {
	for _, tc := range []struct {
		name      string
		input     proto.Message
		summarize func([]byte) RuleSummary
		want      RuleSummary
		valid     bool
	}{
		{
			name: "sites",
			input: &geo.GeoSiteList{Entry: []*geo.GeoSite{
				{Code: "A", Domain: []*geo.Domain{{Type: geo.Domain_Full, Value: "sample"}}},
				{Code: "B", Domain: []*geo.Domain{{Value: "match"}, {Value: "more"}}},
			}},
			summarize: SummarizeGeoSite,
			want:      RuleSummary{Decoded: true, Entries: 2, Rules: 3}, valid: true,
		},
		{
			name: "invalid sites",
			input: &geo.GeoSiteList{Entry: []*geo.GeoSite{
				{Code: "A"}, {Domain: []*geo.Domain{{}, {Type: 99, Value: "unknown"}}},
			}},
			summarize: SummarizeGeoSite,
			want:      RuleSummary{Decoded: true, Entries: 2, Rules: 2, InvalidEntries: 2, InvalidRules: 2},
		},
		{
			name: "prefix boundaries",
			input: &geo.GeoIPList{Entry: []*geo.GeoIP{
				{Code: "A", Cidr: []*geo.CIDR{{Ip: make([]byte, 4), Prefix: 32}, {Ip: make([]byte, 16), Prefix: 128}, {Ip: make([]byte, 4)}}},
			}},
			summarize: SummarizeGeoIP,
			want:      RuleSummary{Decoded: true, Entries: 1, Rules: 3}, valid: true,
		},
		{
			name: "invalid prefixes",
			input: &geo.GeoIPList{Entry: []*geo.GeoIP{
				{Code: "A", Cidr: []*geo.CIDR{{Ip: make([]byte, 3)}, {Ip: make([]byte, 4), Prefix: 33}, {Ip: make([]byte, 16), Prefix: 129}}},
				{},
			}},
			summarize: SummarizeGeoIP,
			want:      RuleSummary{Decoded: true, Entries: 2, Rules: 3, InvalidEntries: 1, InvalidRules: 3},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := proto.Marshal(tc.input)
			if err != nil {
				t.Fatal(err)
			}
			guarded := append([]byte(luaGuardHeader+luaGuardHeader), data...)
			before := bytes.Clone(guarded)
			if got := tc.summarize(guarded); got != tc.want || got.StructurallyValid() != tc.valid {
				t.Fatalf("unexpected counts: %+v", got)
			}
			if !bytes.Equal(before, guarded) {
				t.Error("input was modified")
			}
			if got := tc.summarize(guarded[:len(guarded)-1]); got != (RuleSummary{}) || got.StructurallyValid() {
				t.Error("partial counts exposed for truncated payload")
			}
			if got := tc.summarize(nil); !got.Decoded || got.StructurallyValid() {
				t.Error("empty list must be distinguishable from invalid wire data")
			}
		})
	}
}
