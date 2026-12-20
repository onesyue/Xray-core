package strmatcher_test

import (
	"reflect"
	"testing"

	. "github.com/xtls/xray-core/common/geodata/strmatcher"
)

func TestDomainMatcherGroup(t *testing.T) {
	patterns := []struct {
		Pattern string
		Value   uint32
	}{
		{
			Pattern: "example.com",
			Value:   1,
		},
		{
			Pattern: "google.com",
			Value:   2,
		},
		{
			Pattern: "x.a.com",
			Value:   3,
		},
		{
			Pattern: "a.b.com",
			Value:   4,
		},
		{
			Pattern: "c.a.b.com",
			Value:   5,
		},
		{
			Pattern: "x.y.com",
			Value:   4,
		},
		{
			Pattern: "x.y.com",
			Value:   6,
		},
	}
	testCases := []struct {
		Domain string
		Result []uint32
	}{
		{
			Domain: "x.example.com",
			Result: []uint32{1},
		},
		{
			Domain: "y.com",
			Result: nil,
		},
		{
			Domain: "a.b.com",
			Result: []uint32{4},
		},
		{ // Matches [c.a.b.com, a.b.com]
			Domain: "c.a.b.com",
			Result: []uint32{5, 4},
		},
		{
			Domain: "c.a..b.com",
			Result: nil,
		},
		{
			Domain: ".com",
			Result: nil,
		},
		{
			Domain: "com",
			Result: nil,
		},
		{
			Domain: "",
			Result: nil,
		},
		{
			Domain: "x.y.com",
			Result: []uint32{4, 6},
		},
	}
	g := NewDomainMatcherGroup()
	for _, pattern := range patterns {
		AddMatcherToGroup(g, DomainMatcher(pattern.Pattern), pattern.Value)
	}
	for _, testCase := range testCases {
		r := g.Match(testCase.Domain)
		if !reflect.DeepEqual(r, testCase.Result) {
			t.Error("Failed to match domain: ", testCase.Domain, ", expect ", testCase.Result, ", but got ", r)
		}
	}
}

func TestEmptyDomainMatcherGroup(t *testing.T) {
	g := NewDomainMatcherGroup()
	r := g.Match("example.com")
	if len(r) != 0 {
		t.Error("Expect [], but ", r)
	}
}

func TestDomainMatcherGroupBoundaries(t *testing.T) {
	g := NewDomainMatcherGroup()
	for i, pattern := range []DomainMatcher{"", "example.com", "example.com.", "example.com.", "com.", "Example.COM"} {
		g.AddDomainMatcher(pattern, uint32(i))
	}
	for _, tc := range []struct {
		name, input string
		want        []uint32
	}{
		{"empty", "", []uint32{0}},
		{"root", ".", []uint32{0}},
		{"label boundary", "notexample.com", nil},
		{"raw case", "Example.COM", []uint32{5}},
		{"no implicit folding", "EXAMPLE.COM", nil},
		{"undotted", "x.example.com", []uint32{1}},
		{"dotted duplicates", "x.example.com.", []uint32{2, 3, 4, 0}},
		{"extra dot", "example.com..", []uint32{0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkGroupMatch(t, g, tc.input, tc.want)
		})
	}
}

func checkGroupMatch(t *testing.T, g MatcherGroup, input string, want []uint32) {
	t.Helper()
	if got := g.Match(input); !reflect.DeepEqual(got, want) {
		t.Errorf("Match(%q) = %v, want %v", input, got, want)
	}
	if got := g.MatchAny(input); got != (len(want) != 0) {
		t.Errorf("MatchAny(%q) = %v, want %v", input, got, !got)
	}
}
