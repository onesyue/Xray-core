package strmatcher_test

import (
	"reflect"
	"testing"

	"github.com/xtls/xray-core/common"
	. "github.com/xtls/xray-core/common/geodata/strmatcher"
)

func TestACAutomatonMatcherGroup(t *testing.T) {
	cases1 := []struct {
		pattern string
		mType   Type
		input   string
		output  bool
	}{
		{
			pattern: "example.com",
			mType:   Domain,
			input:   "www.example.com",
			output:  true,
		},
		{
			pattern: "example.com",
			mType:   Domain,
			input:   "example.com",
			output:  true,
		},
		{
			pattern: "example.com",
			mType:   Domain,
			input:   "www.e3ample.com",
			output:  false,
		},
		{
			pattern: "example.com",
			mType:   Domain,
			input:   "xample.com",
			output:  false,
		},
		{
			pattern: "example.com",
			mType:   Domain,
			input:   "xexample.com",
			output:  false,
		},
		{
			pattern: "example.com",
			mType:   Full,
			input:   "example.com",
			output:  true,
		},
		{
			pattern: "example.com",
			mType:   Full,
			input:   "xexample.com",
			output:  false,
		},
	}
	for _, test := range cases1 {
		ac := NewACAutomatonMatcherGroup()
		matcher, err := test.mType.New(test.pattern)
		common.Must(err)
		common.Must(AddMatcherToGroup(ac, matcher, 0))
		ac.Build()
		if m := ac.MatchAny(test.input); m != test.output {
			t.Error("unexpected output: ", m, " for test case ", test)
		}
	}
	{
		cases2Input := []struct {
			pattern string
			mType   Type
		}{
			{
				pattern: "163.com",
				mType:   Domain,
			},
			{
				pattern: "m.126.com",
				mType:   Full,
			},
			{
				pattern: "3.com",
				mType:   Full,
			},
			{
				pattern: "google.com",
				mType:   Substr,
			},
			{
				pattern: "vgoogle.com",
				mType:   Substr,
			},
		}
		ac := NewACAutomatonMatcherGroup()
		for _, test := range cases2Input {
			matcher, err := test.mType.New(test.pattern)
			common.Must(err)
			common.Must(AddMatcherToGroup(ac, matcher, 0))
		}
		ac.Build()
		cases2Output := []struct {
			pattern string
			res     bool
		}{
			{
				pattern: "126.com",
				res:     false,
			},
			{
				pattern: "m.163.com",
				res:     true,
			},
			{
				pattern: "mm163.com",
				res:     false,
			},
			{
				pattern: "m.126.com",
				res:     true,
			},
			{
				pattern: "163.com",
				res:     true,
			},
			{
				pattern: "63.com",
				res:     false,
			},
			{
				pattern: "oogle.com",
				res:     false,
			},
			{
				pattern: "vvgoogle.com",
				res:     true,
			},
		}
		for _, test := range cases2Output {
			if m := ac.MatchAny(test.pattern); m != test.res {
				t.Error("unexpected output: ", m, " for test case ", test)
			}
		}
	}

	{
		cases3Input := []struct {
			pattern string
			mType   Type
		}{
			{
				pattern: "video.google.com",
				mType:   Domain,
			},
			{
				pattern: "gle.com",
				mType:   Domain,
			},
		}
		ac := NewACAutomatonMatcherGroup()
		for _, test := range cases3Input {
			matcher, err := test.mType.New(test.pattern)
			common.Must(err)
			common.Must(AddMatcherToGroup(ac, matcher, 0))
		}
		ac.Build()
		cases3Output := []struct {
			pattern string
			res     bool
		}{
			{
				pattern: "google.com",
				res:     false,
			},
		}
		for _, test := range cases3Output {
			if m := ac.MatchAny(test.pattern); m != test.res {
				t.Error("unexpected output: ", m, " for test case ", test)
			}
		}
	}

	{
		cases4Input := []struct {
			pattern string
			mType   Type
		}{
			{
				pattern: "apis",
				mType:   Substr,
			},
			{
				pattern: "googleapis.com",
				mType:   Domain,
			},
		}
		ac := NewACAutomatonMatcherGroup()
		for _, test := range cases4Input {
			matcher, err := test.mType.New(test.pattern)
			common.Must(err)
			common.Must(AddMatcherToGroup(ac, matcher, 0))
		}
		ac.Build()
		cases4Output := []struct {
			pattern string
			res     bool
		}{
			{
				pattern: "gapis.com",
				res:     true,
			},
		}
		for _, test := range cases4Output {
			if m := ac.MatchAny(test.pattern); m != test.res {
				t.Error("unexpected output: ", m, " for test case ", test)
			}
		}
	}
}

func TestACAutomatonBoundaries(t *testing.T) {
	ac := NewACAutomatonMatcherGroup()
	ac.AddDomainMatcher("Example.COM", 1)
	ac.AddDomainMatcher("example.com", 1)
	ac.AddDomainMatcher("example.com.", 2)
	ac.AddFullMatcher("EXAMPLE.COM.", 3)
	ac.AddDomainMatcher("com.", 4)
	common.Must(ac.Build())
	for _, tc := range []struct {
		name, input string
		want        []uint32
	}{
		{"empty", "", nil},
		{"folded duplicates", "A.ExAmPlE.cOm", []uint32{1, 1}},
		{"empty prefix", ".example.com", []uint32{1, 1}},
		{"not a label", "notexample.com", nil},
		{"dotted", "Example.com.", []uint32{3, 2, 4}},
		{"extra dot", "example.com..", nil},
		{"leading dot", ".example.com.", []uint32{2, 4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkGroupMatch(t, ac, tc.input, tc.want)
		})
	}
}

func TestACAutomatonEmptyPatterns(t *testing.T) {
	ac := NewACAutomatonMatcherGroup()
	ac.AddDomainMatcher("", 1)
	ac.AddFullMatcher("", 2)
	common.Must(ac.Build())
	checkGroupMatch(t, ac, "", []uint32{2, 1})
	checkGroupMatch(t, ac, ".", []uint32{1})
	checkGroupMatch(t, ac, "example.com.", []uint32{1})
	checkGroupMatch(t, ac, "example.com", nil)

	ac = NewACAutomatonMatcherGroup()
	ac.AddSubstrMatcher("", 0)
	ac.AddSubstrMatcher("", 3)
	common.Must(ac.Build())
	checkGroupMatch(t, ac, "", []uint32{0, 3})
	checkGroupMatch(t, ac, "abc", []uint32{0, 3})
}

func TestACAutomatonEscapedBytes(t *testing.T) {
	ac := NewACAutomatonMatcherGroup()
	ac.AddFullMatcher("A.中文", 1)
	ac.AddDomainMatcher("中文", 2)
	ac.AddSubstrMatcher("中", 3)
	ac.AddSubstrMatcher("_", 4)
	ac.AddSubstrMatcher("\xff", 5)
	ac.AddSubstrMatcher("aa", 6)
	ac.AddSubstrMatcher("中", 7)
	common.Must(ac.Build())
	checkGroupMatch(t, ac, "a.中文", []uint32{1, 2, 3, 7})
	checkGroupMatch(t, ac, "a.汉字", nil)
	checkGroupMatch(t, ac, "中_文", []uint32{3, 7, 4})
	checkGroupMatch(t, ac, "x!\xfe", nil)
	checkGroupMatch(t, ac, "x_\xff", []uint32{4, 5})
	// The two intermediate edges for a NUL byte must never match "aa".
	checkGroupMatch(t, ac, "\x00", nil)
	checkGroupMatch(t, ac, "aa\x00", []uint32{6})
	if got := ac.Stats(); got != (BuildStats{FullPatterns: 1, DomainPatterns: 1, SubstrPatterns: 5}) {
		t.Fatalf("stats = %+v", got)
	}
	if n := testing.AllocsPerRun(100, func() {
		ac.MatchAny("a.中文")
		ac.MatchAny("a.汉字")
		ac.Stats()
	}); n != 0 {
		t.Fatalf("MatchAny and Stats allocated %v times", n)
	}
}

func TestACAutomatonFailureChain(t *testing.T) {
	ac := NewACAutomatonMatcherGroup()
	ac.AddSubstrMatcher("abc", 1)
	ac.AddSubstrMatcher("ab", 2)
	ac.AddSubstrMatcher("a", 3)
	ac.AddSubstrMatcher("A", 4)
	common.Must(ac.Build())
	checkGroupMatch(t, ac, "abC", []uint32{1, 2, 3, 4})
}

func TestACAutomatonRebuild(t *testing.T) {
	ac := NewACAutomatonMatcherGroup()
	ac.AddSubstrMatcher("a", 1)
	common.Must(ac.Build())
	// The second "a" follows a fallback to the same node until "aa" is added.
	common.Must(ac.Build())
	checkGroupMatch(t, ac, "aa", []uint32{1, 1})
	ac.AddSubstrMatcher("aa", 2)
	common.Must(ac.Build())
	checkGroupMatch(t, ac, "a", []uint32{1})
	checkGroupMatch(t, ac, "aa", []uint32{2, 1, 1})
}

func TestACAutomatonMatcherGroupSubstr(t *testing.T) {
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
	matcherGroup := NewACAutomatonMatcherGroup()
	for id, entry := range patterns {
		matcher, err := entry.mType.New(entry.pattern)
		common.Must(err)
		common.Must(AddMatcherToGroup(matcherGroup, matcher, uint32(id)))
	}
	matcherGroup.Build()
	for _, test := range cases {
		if r := matcherGroup.Match(test.input); !reflect.DeepEqual(r, test.output) {
			t.Error("unexpected output: ", r, " for test case ", test)
		}
	}
}

// See https://github.com/v2fly/v2ray-core/issues/92#issuecomment-673238489
func TestACAutomatonMatcherGroupAsIndexMatcher(t *testing.T) {
	rules := []struct {
		Type   Type
		Domain string
	}{
		// Regex not supported by ACAutomationMatcherGroup
		// {
		// 	Type:   Regex,
		// 	Domain: "apis\\.us$",
		// },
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
			Output: []uint32{2, 6 /*, 1*/},
		},
		{
			Input:  "example.com",
			Output: []uint32{10, 4},
		},
	}
	matcherGroup := NewACAutomatonMatcherGroup()
	for i, rule := range rules {
		matcher, err := rule.Type.New(rule.Domain)
		common.Must(err)
		common.Must(AddMatcherToGroup(matcherGroup, matcher, uint32(i+2)))
	}
	matcherGroup.Build()
	for _, test := range cases {
		if m := matcherGroup.Match(test.Input); !reflect.DeepEqual(m, test.Output) {
			t.Error("unexpected output: ", m, " for test case ", test)
		}
	}
}
