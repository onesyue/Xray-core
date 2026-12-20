package strmatcher

import "runtime"

// A MphIndexMatcher is divided into three parts:
// 1. `full` and `domain` patterns are matched by Rabin-Karp algorithm and minimal perfect hash table;
// 2. `substr` patterns are matched by ac automaton;
// 3. `regex` patterns are matched with the regex library.
type MphIndexMatcher struct {
	count uint32
	mph   *MphMatcherGroup
	ac    *ACAutomatonMatcherGroup
	regex *SimpleMatcherGroup
}

func NewMphIndexMatcher() *MphIndexMatcher {
	return new(MphIndexMatcher)
}

// Add implements IndexMatcher.Add.
func (g *MphIndexMatcher) Add(matcher Matcher) uint32 {
	g.count++
	index := g.count

	switch matcher := matcher.(type) {
	case nil:
		// Preserve the reserved index without installing a nil fallback.
		return index
	case FullMatcher:
		if g.mph == nil {
			g.mph = NewMphMatcherGroup()
		}
		g.mph.AddFullMatcher(matcher, index)
	case DomainMatcher:
		if g.mph == nil {
			g.mph = NewMphMatcherGroup()
		}
		g.mph.AddDomainMatcher(matcher, index)
	case SubstrMatcher:
		if g.ac == nil {
			g.ac = NewACAutomatonMatcherGroup()
		}
		g.ac.AddSubstrMatcher(matcher, index)
	default:
		if g.regex == nil {
			g.regex = &SimpleMatcherGroup{}
		}
		g.regex.AddMatcher(matcher, index)
	}

	return index
}

// Build implements IndexMatcher.Build.
func (g *MphIndexMatcher) Build() error {
	if g.mph != nil {
		runtime.GC() // peak mem
		if err := g.mph.Build(); err != nil {
			return err
		}
	}
	runtime.GC() // peak mem
	if g.ac != nil {
		g.ac.Build()
		runtime.GC() // peak mem
	}
	return nil
}

// BuildWithStats builds the index once, like Build. Only this path inspects
// the build entries and the resulting placement table for diagnostics.
func (g *MphIndexMatcher) BuildWithStats() (BuildStats, error) {
	var stats BuildStats
	if g.mph != nil {
		// Build releases entries. Exclude synthetic parents for leading dots.
		for _, entry := range g.mph.entries {
			switch entry.kind {
			case mphKindFull:
				stats.FullPatterns++
			case mphKindDomain:
				stats.DomainPatterns++
			}
		}
	}
	if g.ac != nil {
		for i := range g.ac.values {
			stats.SubstrPatterns += len(g.ac.values[i][Substr])
		}
	}
	if g.regex != nil {
		stats.FallbackPatterns = len(g.regex.matchers)
	}
	err := g.Build()
	if err == errMphBuilt {
		// The original build entries are no longer available.
		return BuildStats{}, err
	}
	if g.mph == nil {
		return stats, err
	}
	if err == errMphCollision {
		stats.HashCollisions = len(mphMultipliers)
		return stats, err
	}
	for i, mul := range mphMultipliers {
		if g.mph.mul == mul {
			stats.HashCollisions = i
			break
		}
	}
	// The builder tries seeds consecutively, starting at zero.
	for _, seed := range g.mph.level0 {
		stats.SeedCollisions += uint64(seed)
	}
	return stats, err
}

// Match implements IndexMatcher.Match.
func (g *MphIndexMatcher) Match(input string) []uint32 {
	var result []uint32
	if g.mph != nil {
		result = g.mph.Match(input) // a new slice, returned without another copy
	}
	if g.ac != nil {
		result = append(result, g.ac.match(input, true)...)
	}
	if g.regex != nil {
		result = append(result, g.regex.Match(input)...)
	}
	return result
}

// MatchAny implements IndexMatcher.MatchAny.
func (g *MphIndexMatcher) MatchAny(input string) bool {
	if g.mph != nil && g.mph.MatchAny(input) {
		return true
	}
	if g.ac != nil && g.ac.MatchAny(input) {
		return true
	}
	return g.regex != nil && g.regex.MatchAny(input)
}

// Size implements IndexMatcher.Size.
func (g *MphIndexMatcher) Size() uint32 {
	return g.count
}

// MatchAnyWithStats reports the same decision as MatchAny and its fallback cost.
func (g *MphIndexMatcher) MatchAnyWithStats(input string) LookupStats {
	index := *g
	index.regex = nil
	return lookupWithFallback(index.MatchAny(input), g.regex, input)
}
