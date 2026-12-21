package strmatcher

import (
	"math"
	"slices"
	"sort"
	"strings"
)

// SubstrMatcherGroup is implementation of MatcherGroup,
// It is simply implmeneted to comply with the priority specification of Substr matchers.
type SubstrMatcherGroup struct {
	patterns []string
	values   []uint32
}

// AddSubstrMatcher implements MatcherGroupForSubstr.AddSubstrMatcher.
func (g *SubstrMatcherGroup) AddSubstrMatcher(matcher SubstrMatcher, value uint32) {
	g.patterns = append(g.patterns, matcher.Pattern())
	g.values = append(g.values, value)
}

// Match implements MatcherGroup.Match.
func (g *SubstrMatcherGroup) Match(input string) []uint32 {
	// Keep the packed result for ordinary lookups. Neither the byte
	// offset nor the registration index may be silently truncated.
	wide := len(input) > math.MaxUint16 || len(g.patterns) > math.MaxUint16+1
	type hit struct{ pos, index int }
	var hits []hit
	var result []uint32
	for i, pattern := range g.patterns {
		for j := strings.LastIndex(input, pattern); j != -1; j = strings.LastIndex(input[:j], pattern) {
			if wide {
				hits = append(hits, hit{j, i})
			} else {
				result = append(result, uint32(j)<<16|uint32(i))
			}
			if pattern == "" {
				// LastIndex would return len(input) forever. Emit once at the end.
				break
			}
		}
	}
	if len(hits) != 0 {
		slices.SortFunc(hits, func(a, b hit) int {
			if a.pos != b.pos {
				return a.pos - b.pos
			}
			return a.index - b.index
		})
		result = make([]uint32, len(hits))
		for i, h := range hits {
			result[i] = g.values[h.index]
		}
		return result
	}
	// sort.Slice will trigger allocation no matter what input is. See https://github.com/golang/go/issues/17332
	// We optimize the sorting by length to prevent memory allocation as possible.
	switch len(result) {
	case 0:
		return nil
	case 1:
		// No need to sort
	case 2:
		// Do a simple swap if unsorted
		if result[0] > result[1] {
			result[0], result[1] = result[1], result[0]
		}
	default:
		// Sort the match results in dictionary order, so that:
		//   1. Pattern matched at smaller position (meaning matched further) takes precedence.
		//   2. When patterns matched at same position, pattern with smaller index (meaning inserted early) takes precedence.
		sort.Slice(result, func(i, j int) bool { return result[i] < result[j] })
	}
	for i, entry := range result {
		result[i] = g.values[entry&0xffff] // Get pattern value from its index (the lower 16 bit)
	}
	return result
}

// MatchAny implements MatcherGroup.MatchAny.
func (g *SubstrMatcherGroup) MatchAny(input string) bool {
	for _, pattern := range g.patterns {
		if strings.Contains(input, pattern) {
			return true
		}
	}
	return false
}
