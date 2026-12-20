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
