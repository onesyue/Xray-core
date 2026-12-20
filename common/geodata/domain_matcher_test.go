package geodata

import (
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/geodata/strmatcher"
	"github.com/xtls/xray-core/common/utils"
)

func TestCompactDomainMatcher_PreservesCustomRuleIndices(t *testing.T) {
	factory := &CompactMphDomainMatcherFactory{shared: utils.NewWeakCacheMap[string, strmatcher.MphValueMatcher]()}
	matcher, err := factory.BuildMatcher([]*DomainRule{
		{Value: &DomainRule_Custom{Custom: &Domain{Type: Domain_Full, Value: "example.com"}}},
		{Value: &DomainRule_Custom{Custom: &Domain{Type: Domain_Domain, Value: "example.com"}}},
	})
	if err != nil {
		t.Fatalf("BuildMatcher() failed: %v", err)
	}

	got := matcher.Match("example.com")
	slices.Sort(got)

	want := []uint32{0, 1}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Match() = %v, want %v", got, want)
	}
}

func TestCompactDomainMatcher_PreservesMixedRuleIndices(t *testing.T) {
	t.Setenv("xray.location.asset", filepath.Join("..", "..", "resources"))

	factory := &CompactMphDomainMatcherFactory{shared: utils.NewWeakCacheMap[string, strmatcher.MphValueMatcher]()}
	matcher, err := factory.BuildMatcher([]*DomainRule{
		{Value: &DomainRule_Geosite{Geosite: &GeoSiteRule{File: DefaultGeoSiteDat, Code: "CN"}}},
		{Value: &DomainRule_Custom{Custom: &Domain{Type: Domain_Full, Value: "163.com"}}},
	})
	if err != nil {
		t.Fatalf("BuildMatcher() failed: %v", err)
	}

	got := matcher.Match("163.com")
	slices.Sort(got)

	want := []uint32{0, 1}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Match() = %v, want %v", got, want)
	}
}

func TestMphDomainMatcher_MatchReturnsDetachedSlice(t *testing.T) {
	matcher, err := (&MphDomainMatcherFactory{shared: utils.NewWeakCacheMap[string, strmatcher.MphValueMatcher]()}).
		BuildMatcher([]*DomainRule{
			{Value: &DomainRule_Custom{Custom: &Domain{Type: Domain_Full, Value: "example.com"}}},
			{Value: &DomainRule_Custom{Custom: &Domain{Type: Domain_Domain, Value: "example.com"}}},
		})
	if err != nil {
		t.Fatalf("BuildMatcher() failed: %v", err)
	}

	got := matcher.Match("example.com")
	if !reflect.DeepEqual(got, []uint32{0, 1}) {
		t.Fatalf("Match() = %v, want %v", got, []uint32{0, 1})
	}

	got[0] = 1

	gotAgain := matcher.Match("example.com")
	if !reflect.DeepEqual(gotAgain, []uint32{0, 1}) {
		t.Fatalf("Match() after caller mutation = %v, want %v", gotAgain, []uint32{0, 1})
	}
}

// DNS sorts every Match result in place, so a matcher must never hand out a
// slice it keeps, also when only its keyword or regex part matches.
func TestDomainMatcher_MatchResultsCanBeSortedConcurrently(t *testing.T) {
	t.Setenv("xray.location.asset", filepath.Join("..", "..", "resources"))

	rules := []*DomainRule{
		{Value: &DomainRule_Custom{Custom: &Domain{Type: Domain_Full, Value: "example.com"}}},
		{Value: &DomainRule_Custom{Custom: &Domain{Type: Domain_Domain, Value: "example.com"}}},
		{Value: &DomainRule_Custom{Custom: &Domain{Type: Domain_Substr, Value: "exam"}}},
		{Value: &DomainRule_Custom{Custom: &Domain{Type: Domain_Regex, Value: `^ex.*\.org$`}}},
		{Value: &DomainRule_Custom{Custom: &Domain{Type: Domain_Substr, Value: "exam"}}},
		{Value: &DomainRule_Geosite{Geosite: &GeoSiteRule{File: DefaultGeoSiteDat, Code: "CN"}}},
		{Value: &DomainRule_Custom{Custom: &Domain{Type: Domain_Full, Value: "only.full.test"}}},
	}
	cases := []struct {
		input string
		want  []uint32
	}{
		{"example.com", []uint32{0, 1, 2, 4}},
		{"www.example.com", []uint32{1, 2, 4}},
		{"exam.net", []uint32{2, 4}}, // keyword part only
		{"example.org", []uint32{2, 3, 4}},
		{"163.com", []uint32{5}},
		{"www.163.com", []uint32{5}},
		{"only.full.test", []uint32{6}}, // full part only
		{"nomatch.test", nil},
	}
	factories := map[string]DomainMatcherFactory{
		"mph":     &MphDomainMatcherFactory{shared: utils.NewWeakCacheMap[string, strmatcher.MphValueMatcher]()},
		"compact": &CompactMphDomainMatcherFactory{shared: utils.NewWeakCacheMap[string, strmatcher.MphValueMatcher]()},
	}
	for name, factory := range factories {
		t.Run(name, func(t *testing.T) {
			matcher, err := factory.BuildMatcher(rules)
			if err != nil {
				t.Fatalf("BuildMatcher() failed: %v", err)
			}
			for _, c := range cases {
				got := matcher.Match(c.input)
				if sorted := slices.Sorted(slices.Values(got)); !slices.Equal(sorted, c.want) {
					t.Fatalf("Match(%q) = %v, want %v", c.input, sorted, c.want)
				}
				got = got[:cap(got)]
				for j := range got {
					got[j] = ^uint32(0)
				}
				if again := slices.Sorted(slices.Values(matcher.Match(c.input))); !slices.Equal(again, c.want) {
					t.Fatalf("Match(%q) after caller mutation = %v, want %v", c.input, again, c.want)
				}
			}

			var wg sync.WaitGroup
			for range 8 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for range 500 {
						for _, c := range cases {
							got := matcher.Match(c.input)
							slices.Sort(got)
							if !slices.Equal(got, c.want) {
								t.Errorf("Match(%q) = %v, want %v", c.input, got, c.want)
								return
							}
						}
					}
				}()
			}
			wg.Wait()
		})
	}
}

func TestDomainMatcherCachePreservesRuleBoundaries(t *testing.T) {
	t.Setenv("xray.location.asset", writeAssetFixtures(t)[0].dir)
	factory := &MphDomainMatcherFactory{shared: utils.NewWeakCacheMap[string, strmatcher.MphValueMatcher]()}
	build := func(patterns ...string) DomainMatcher {
		t.Helper()
		rules, err := ParseDomainRules(append(patterns, "geosite:shared"), Domain_Substr)
		if err != nil {
			t.Fatal(err)
		}
		m, err := factory.BuildMatcher(rules)
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	separate := build("regexp:^first$", "full:second.test")
	combined := build("regexp:^first$,Full:second.test")
	if !separate.MatchAny("second.test") || combined.MatchAny("second.test") {
		t.Fatal("one pattern containing a separator reused the matcher for two rules")
	}
}

func TestDomainMatcherBoundaries(t *testing.T) {
	t.Setenv("xray.location.asset", writeAssetFixtures(t)[0].dir)
	rules, err := ParseDomainRules([]string{
		"full:EXAMPLE.test.", "domain:Example.Test.", "keyword:ExAm",
		"regexp:^api[0-9]+[.]test$", "geosite:shared", "dotless:foo|bar", "regexp:.*",
	}, Domain_Substr)
	if err != nil {
		t.Fatal(err)
	}
	for name, factory := range map[string]DomainMatcherFactory{
		"mph": &MphDomainMatcherFactory{}, "compact": &CompactMphDomainMatcherFactory{},
	} {
		t.Run(name, func(t *testing.T) {
			m, err := factory.BuildMatcher(rules)
			if err != nil {
				t.Fatal(err)
			}
			for _, tc := range []struct {
				input string
				want  []uint32
			}{
				{"EXAMPLE.test.", []uint32{0, 1, 2, 6}},
				{"_svc.Example.Test", []uint32{1, 2, 6}},
				{"BADexample.test", []uint32{2, 6}},
				{"Api2.Test.", []uint32{3, 6}},
				{"FIRST.EXAMPLE.", []uint32{2, 4, 6}},
				{"FOO|bar", []uint32{5, 6}},
				{strings.Repeat("a", 63), []uint32{6}},
			} {
				got := m.Match(tc.input)
				slices.Sort(got)
				if !slices.Equal(got, tc.want) || !m.MatchAny(tc.input) {
					t.Errorf("Match(%q) = %v, want %v and MatchAny true", tc.input, got, tc.want)
				}
			}
			for _, input := range []string{"", ".", "..", ".example.test", "example..test", "example.test..",
				" example.test", "example.test\t", "a\x00.test", "a\u3000.test", "a\xff.test", "a:443", "a/test",
				"-a.test", "a-.test", strings.Repeat("a", 64), strings.Repeat("abc.", 64)} {
				if got := m.Match(input); len(got) != 0 || m.MatchAny(input) {
					t.Errorf("invalid domain %q matched %v", input, got)
				}
			}
			cached, err := factory.BuildMatcher(rules)
			if err != nil || !slices.Contains(cached.Match("FIRST.EXAMPLE."), 4) || cached.MatchAny("") {
				t.Fatalf("cached matcher did not preserve boundaries: %v", err)
			}
		})
	}
}

func TestDomainMatcherRejectsMalformedRules(t *testing.T) {
	for name, rule := range map[string]*DomainRule{
		"nil rule":           nil,
		"missing value":      {},
		"nil custom wrapper": {Value: (*DomainRule_Custom)(nil)},
		"nil site wrapper":   {Value: (*DomainRule_Geosite)(nil)},
		"missing custom":     {Value: &DomainRule_Custom{}},
		"missing site":       {Value: &DomainRule_Geosite{}},
		"blank code":         {Value: &DomainRule_Geosite{Geosite: &GeoSiteRule{File: DefaultGeoSiteDat, Code: " "}}},
		"empty substring":    {Value: &DomainRule_Custom{Custom: &Domain{Type: Domain_Substr}}},
		"blank regex":        {Value: &DomainRule_Custom{Custom: &Domain{Type: Domain_Regex, Value: "\t"}}},
		"empty label":        {Value: &DomainRule_Custom{Custom: &Domain{Type: Domain_Domain, Value: "a..test"}}},
		"root":               {Value: &DomainRule_Custom{Custom: &Domain{Type: Domain_Full, Value: "."}}},
	} {
		t.Run(name, func(t *testing.T) {
			for _, f := range []DomainMatcherFactory{&MphDomainMatcherFactory{}, &CompactMphDomainMatcherFactory{}} {
				if m, err := f.BuildMatcher([]*DomainRule{rule}); err == nil || m != nil {
					t.Errorf("%T accepted malformed rule", f)
				}
			}
		})
	}
}
