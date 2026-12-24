package strmatcher_test

import (
	"reflect"
	"testing"

	"github.com/xtls/xray-core/common"
	. "github.com/xtls/xray-core/common/geodata/strmatcher"
)

func TestMphIndexMatcher(t *testing.T) {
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
		{
			Input:  "apis.org",
			Output: []uint32{2, 6},
		},
	}
	matcherGroup := NewMphIndexMatcher()
	for _, rule := range rules {
		matcher, err := rule.Type.New(rule.Domain)
		common.Must(err)
		matcherGroup.Add(matcher)
	}
	matcherGroup.Build()
	for _, test := range cases {
		m := matcherGroup.Match(test.Input)
		if !reflect.DeepEqual(m, test.Output) {
			t.Error("unexpected output: ", m, " for test case ", test)
		}
		clear(m) // the caller owns the result, so this must not change the next one
		if m := matcherGroup.Match(test.Input); !reflect.DeepEqual(m, test.Output) {
			t.Error("unexpected output after clearing the previous one: ", m, " for test case ", test)
		}
	}
}

func TestMphIndexBuildStats(t *testing.T) {
	g := NewMphIndexMatcher()
	g.Add(DomainMatcher(".example.com"))
	g.Add(DomainMatcher("example.com"))
	g.Add(FullMatcher("EXAMPLE.COM"))
	g.Add(SubstrMatcher(""))
	g.Add(SubstrMatcher("A"))
	g.Add(SubstrMatcher("a"))
	stats, err := g.BuildWithStats()
	common.Must(err)
	if stats.FullPatterns != 1 || stats.DomainPatterns != 2 || stats.SubstrPatterns != 3 ||
		stats.FallbackPatterns != 0 || stats.HashCollisions != 0 {
		t.Errorf("synthetic parents and folded keys must not change counts: %+v", stats)
	}
	checkGroupMatch(t, g, "x.example.com", []uint32{1, 2, 5, 6, 4})
	if stats, err := g.BuildWithStats(); err == nil || stats != (BuildStats{}) {
		t.Errorf("rebuild returned %+v, %v", stats, err)
	}
	checkGroupMatch(t, g, "example.com", []uint32{3, 2, 5, 6, 4})
}

func TestMphIndexNilReservesIndex(t *testing.T) {
	g := NewMphIndexMatcher()
	g.Add(nil)
	g.Add(FullMatcher("example.com"))
	stats, err := g.BuildWithStats()
	common.Must(err)
	if stats != (BuildStats{FullPatterns: 1}) || g.Size() != 2 {
		t.Fatalf("counts %+v, size %d", stats, g.Size())
	}
	checkGroupMatch(t, g, "example.com", []uint32{2})
	checkGroupMatch(t, g, "miss", nil)
}
