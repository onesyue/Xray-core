package strmatcher_test

import (
	"slices"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common"
	. "github.com/xtls/xray-core/common/geodata/strmatcher"
)

func TestInvalidMatcherPatterns(t *testing.T) {
	for _, tc := range []struct {
		name    string
		kind    Type
		pattern string
	}{
		{"unknown type", Type(255), "abc"},
		{"malformed regexp", Regex, "["},
		{"invalid UTF-8", Domain, "a.\xff"},
		{"invalid label", Full, "空 格"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if m, err := tc.kind.NewDomainPattern(tc.pattern); err == nil || m != nil {
				t.Errorf("NewDomainPattern(%q) = (%v, %v)", tc.pattern, m, err)
			}
		})
	}
}

func TestDomainSetEmptyPattern(t *testing.T) {
	for _, empty := range []*DomainMatcherSet{nil, {}} {
		if empty.MatchAny("") || empty.MatchAny("example") {
			t.Fatal("uninitialized set returned a match")
		}
	}
	set := NewDomainMatcherSet()
	set.AddDomainMatcher("")
	for _, input := range []string{"", ".", "例子.", "例子"} {
		if set.MatchAny(input) != DomainMatcher("").Match(input) {
			t.Errorf("empty domain set mismatch for %q", input)
		}
	}
}

func TestNilMatcherRegistrations(t *testing.T) {
	var re *RegexMatcher
	if re.Match("") || new(RegexMatcher).Match("") || re.Pattern() != "" {
		t.Fatal("missing regex must not behave like a compiled empty pattern")
	}
	empty, err := Regex.New("")
	common.Must(err)
	if !empty.Match("") {
		t.Fatal("compiled empty pattern should match")
	}
	for _, g := range []diagnosticIndex{NewLinearIndexMatcher(), NewMphIndexMatcher()} {
		g.Add(nil)
		g.Add(re)
		g.Add((*customMatcher)(nil))
		if idx := g.Add(DomainMatcher("example")); idx != 4 {
			t.Fatalf("%T: reserved index lost, got %d", g, idx)
		}
		stats, err := g.BuildWithStats()
		common.Must(err)
		if stats != (BuildStats{DomainPatterns: 1}) || g.MatchAnyWithStats("") != (LookupStats{}) {
			t.Fatalf("%T: counted a missing matcher: %+v", g, stats)
		}
		checkGroupMatch(t, g, "example", []uint32{4})
		checkGroupMatch(t, g, "miss", nil)
	}
	any := NewLinearAnyMatcher()
	any.Add(nil)
	any.Add(re)
	if any.MatchAny("x") || any.MatchAnyWithStats("x") != (LookupStats{}) {
		t.Fatal("missing matcher registered in set")
	}
	var combiner MphValueMatcherCombiner
	combiner.Add(nil, 1)
	checkGroupMatch(t, &combiner, "x", nil)
	if AddMatcherToGroup((*SimpleMatcherGroup)(nil), empty, 1) == nil ||
		AddMatcherToSet((*SimpleMatcherSet)(nil), empty) == nil ||
		AddMatcherToGroup(new(SimpleMatcherGroup), re, 1) == nil ||
		AddMatcherToSet(new(SimpleMatcherSet), nil) == nil {
		t.Fatal("expected errors for nil groups, sets or matchers")
	}
}

func TestConcurrentMatcherLookups(t *testing.T) {
	re, err := Regex.New("^例子$")
	common.Must(err)
	indices := []diagnosticIndex{NewLinearIndexMatcher(), NewMphIndexMatcher()}
	values := []ValueMatcher{NewLinearValueMatcher(), NewMphValueMatcher()}
	ac := NewACAutomatonMatcherGroup()
	ac.AddSubstrMatcher("例", 1)
	ac.AddSubstrMatcher("", 2)
	common.Must(ac.Build())
	for i, m := range []Matcher{FullMatcher("例子"), DomainMatcher("例子"), SubstrMatcher("例"), re} {
		for _, g := range indices {
			g.Add(m)
		}
		for _, g := range values {
			g.Add(m, uint32(i+1))
		}
	}
	for _, g := range indices {
		common.Must(g.Build())
	}
	for _, g := range values {
		common.Must(g.Build())
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 32 {
				checkGroupMatch(t, ac, "例子", []uint32{1, 2})
				if ac.Stats() != (BuildStats{SubstrPatterns: 2}) {
					t.Error("unexpected concurrent stats")
				}
				for _, g := range indices {
					checkOwnedMatches(t, g)
					if g.MatchAnyWithStats("汉字") != (LookupStats{FallbackChecks: 1}) {
						t.Errorf("%T: unexpected fallback stats", g)
					}
				}
				for _, g := range values {
					checkOwnedMatches(t, g)
				}
			}
		})
	}
	wg.Wait()
}

func checkOwnedMatches(t *testing.T, g MatcherGroup) {
	t.Helper()
	for input, want := range map[string][]uint32{"例子": {1, 2, 3, 4}, "例": {3}, "汉字": nil} {
		got := g.Match(input)
		if !slices.Equal(got, want) || g.MatchAny(input) != (len(want) != 0) {
			t.Errorf("%T.Match(%q) = %v, want %v", g, input, got, want)
		}
		clear(got) // Concurrent callers own their index/value slices.
	}
}
