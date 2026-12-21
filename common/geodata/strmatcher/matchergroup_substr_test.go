package strmatcher_test

import (
	"reflect"
	"strings"
	"testing"

	"github.com/xtls/xray-core/common"
	. "github.com/xtls/xray-core/common/geodata/strmatcher"
)

func TestSubstrMatcherBoundaries(t *testing.T) {
	group := new(SubstrMatcherGroup)
	linear := NewLinearValueMatcher()
	for i, pattern := range []SubstrMatcher{"", "界", "", "甲"} {
		group.AddSubstrMatcher(pattern, uint32(i))
		linear.Add(pattern, uint32(i))
	}
	common.Must(linear.Build())
	for _, g := range []MatcherGroup{group, linear} {
		checkGroupMatch(t, g, "", []uint32{0, 2})
		checkGroupMatch(t, g, "甲界", []uint32{3, 1, 0, 2})
		// The second match would sort before the first with 16-bit offsets.
		input := "x甲" + strings.Repeat("-", 65536-len("x甲")) + "界"
		checkGroupMatch(t, g, input, []uint32{3, 1, 0, 2})
	}
}

func TestSubstrMatcherLargeIndex(t *testing.T) {
	g := new(SubstrMatcherGroup)
	for i := range 1 << 16 {
		g.AddSubstrMatcher("miss", uint32(i))
	}
	g.AddSubstrMatcher("hit", 123)
	checkGroupMatch(t, g, "hit", []uint32{123})
}

func TestSubstrMatcherGroup(t *testing.T) {
	patterns := []struct {
		pattern string
		mType   Type
	}{
		{
			pattern: "apis",
			mType:   Substr,
		},
		{
			pattern: "google",
			mType:   Substr,
		},
		{
			pattern: "apis",
			mType:   Substr,
		},
	}
	cases := []struct {
		input  string
		output []uint32
	}{
		{
			input:  "google.com",
			output: []uint32{1},
		},
		{
			input:  "apis.com",
			output: []uint32{0, 2},
		},
		{
			input:  "googleapis.com",
			output: []uint32{1, 0, 2},
		},
		{
			input:  "fonts.googleapis.com",
			output: []uint32{1, 0, 2},
		},
		{
			input:  "apis.googleapis.com",
			output: []uint32{0, 2, 1, 0, 2},
		},
	}
	matcherGroup := &SubstrMatcherGroup{}
	for id, entry := range patterns {
		matcher, err := entry.mType.New(entry.pattern)
		common.Must(err)
		common.Must(AddMatcherToGroup(matcherGroup, matcher, uint32(id)))
	}
	for _, test := range cases {
		if r := matcherGroup.Match(test.input); !reflect.DeepEqual(r, test.output) {
			t.Error("unexpected output: ", r, " for test case ", test)
		}
	}
}
