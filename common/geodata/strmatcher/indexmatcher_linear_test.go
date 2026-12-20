package strmatcher_test

import (
	"reflect"
	"testing"

	"github.com/xtls/xray-core/common"
	. "github.com/xtls/xray-core/common/geodata/strmatcher"
)

// See https://github.com/v2fly/v2ray-core/issues/92#issuecomment-673238489
func TestLinearIndexMatcher(t *testing.T) {
	rules := []struct {
		Type   Type
		Domain string
	}{
		{
			Type:   Regex,
			Domain: "apis\\.us$",
		},
		{
			Type:   Substr,
			Domain: "apis",
		},
		{
			Type:   Domain,
			Domain: "googleapis.com",
		},
		{
			Type:   Domain,
			Domain: "com",
		},
		{
			Type:   Full,
			Domain: "www.baidu.com",
		},
		{
			Type:   Substr,
			Domain: "apis",
		},
		{
			Type:   Domain,
			Domain: "googleapis.com",
		},
		{
			Type:   Full,
			Domain: "fonts.googleapis.com",
		},
		{
			Type:   Full,
			Domain: "www.baidu.com",
		},
		{
			Type:   Domain,
			Domain: "example.com",
		},
	}
	cases := []struct {
		Input  string
		Output []uint32
	}{
		{
			Input:  "www.baidu.com",
			Output: []uint32{5, 9, 4},
		},
		{
			Input:  "fonts.googleapis.com",
			Output: []uint32{8, 3, 7, 4, 2, 6},
		},
		{
			Input:  "example.googleapis.com",
			Output: []uint32{3, 7, 4, 2, 6},
		},
		{
			Input:  "testapis.us",
			Output: []uint32{2, 6, 1},
		},
		{
			Input:  "example.com",
			Output: []uint32{10, 4},
		},
	}
	matcherGroup := NewLinearIndexMatcher()
	for _, rule := range rules {
		matcher, err := rule.Type.New(rule.Domain)
		common.Must(err)
		matcherGroup.Add(matcher)
	}
	matcherGroup.Build()
	for _, test := range cases {
		if m := matcherGroup.Match(test.Input); !reflect.DeepEqual(m, test.Output) {
			t.Error("unexpected output: ", m, " for test case ", test)
		}
	}
}

func TestIndexMatcherEmptyPatterns(t *testing.T) {
	for _, tc := range []struct {
		name string
		g    IndexMatcher
	}{
		{"linear", NewLinearIndexMatcher()},
		{"mph", NewMphIndexMatcher()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := tc.g
			g.Add(SubstrMatcher(""))
			g.Add(DomainMatcher(""))
			g.Add(FullMatcher(""))
			g.Add(SubstrMatcher(""))
			g.Add(SubstrMatcher("foo"))
			common.Must(g.Build())
			checkGroupMatch(t, g, "", []uint32{3, 2, 1, 4})
			checkGroupMatch(t, g, "foo.", []uint32{2, 5, 1, 4})
			checkGroupMatch(t, g, "bar", []uint32{1, 4})
			clear(g.Match("bar"))
			checkGroupMatch(t, g, "bar", []uint32{1, 4})
		})
	}
}

func TestIndexMatcherSubstrPriority(t *testing.T) {
	for _, g := range []IndexMatcher{NewLinearIndexMatcher(), NewMphIndexMatcher()} {
		g.Add(SubstrMatcher("f"))
		g.Add(SubstrMatcher("foo"))
		g.Add(SubstrMatcher(""))
		g.Add(SubstrMatcher("fo"))
		g.Add(SubstrMatcher("f"))
		common.Must(g.Build())
		checkGroupMatch(t, g, "foo", []uint32{1, 2, 4, 5, 3})
		checkGroupMatch(t, g, "ffoo", []uint32{1, 5, 1, 2, 4, 5, 3})
	}
}

func TestLinearAnyEmptyDomain(t *testing.T) {
	g := NewLinearAnyMatcher()
	g.Add(DomainMatcher(""))
	for _, input := range []string{"", ".", "foo.", "foo", "a.b"} {
		if got := g.MatchAny(input); got != DomainMatcher("").Match(input) {
			t.Errorf("MatchAny(%q) = %v", input, got)
		}
	}
}

type diagnosticIndex interface {
	IndexMatcher
	BuildWithStats() (BuildStats, error)
	MatchAnyWithStats(string) LookupStats
}

// A distinct concrete type must use the generic fallback even though its
// embedded matcher reports Full.
type customMatcher struct{ FullMatcher }

func TestMatcherDiagnostics(t *testing.T) {
	re, err := Regex.New("^regex$")
	common.Must(err)
	linear, mph, any := NewLinearIndexMatcher(), NewMphIndexMatcher(), NewLinearAnyMatcher()
	for _, m := range []Matcher{
		FullMatcher("full"), FullMatcher("full"), DomainMatcher("example.com"),
		SubstrMatcher("part"), SubstrMatcher("part"), re,
		customMatcher{"custom"},
	} {
		linear.Add(m)
		mph.Add(m)
		any.Add(m)
	}
	for _, g := range []diagnosticIndex{linear, mph} {
		stats, err := g.BuildWithStats()
		common.Must(err)
		if stats.FullPatterns != 2 || stats.DomainPatterns != 1 || stats.SubstrPatterns != 2 ||
			stats.FallbackPatterns != 2 || g.Size() != 7 {
			t.Fatalf("%T: counts %+v, size %d", g, stats, g.Size())
		}
	}
	for _, tc := range []struct {
		input  string
		want   []uint32
		checks int
	}{
		{"full", []uint32{1, 2}, 0},
		{"x.example.com", []uint32{3}, 0},
		{"partial", []uint32{4, 5}, 0},
		{"regex", []uint32{6}, 1},
		{"custom", []uint32{7}, 2},
		{"miss", nil, 2},
	} {
		t.Run(tc.input, func(t *testing.T) {
			t.Parallel() // Concurrent readers share all three built matchers.
			want := LookupStats{Matched: len(tc.want) != 0, FallbackChecks: tc.checks}
			for _, g := range []diagnosticIndex{linear, mph} {
				checkGroupMatch(t, g, tc.input, tc.want)
				if got := g.MatchAnyWithStats(tc.input); got != want {
					t.Errorf("%T: got %+v, want %+v", g, got, want)
				}
				clear(g.Match(tc.input))
				checkGroupMatch(t, g, tc.input, tc.want)
			}
			if got := any.MatchAnyWithStats(tc.input); got != want || got.Matched != any.MatchAny(tc.input) {
				t.Errorf("LinearAnyMatcher: got %+v, want %+v", got, want)
			}
		})
	}
}

func TestEmptyIndexDiagnostics(t *testing.T) {
	for _, g := range []diagnosticIndex{NewLinearIndexMatcher(), NewMphIndexMatcher()} {
		stats, err := g.BuildWithStats()
		common.Must(err)
		if stats != (BuildStats{}) || g.MatchAnyWithStats("") != (LookupStats{}) {
			t.Errorf("%T: unexpected nonzero diagnostics", g)
		}
	}
}
