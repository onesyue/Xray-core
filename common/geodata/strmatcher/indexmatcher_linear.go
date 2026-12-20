package strmatcher

// BuildStats counts registrations, including duplicates, without retaining
// patterns. FallbackPatterns counts regular expressions and custom matchers.
type BuildStats struct {
	FullPatterns     int
	DomainPatterns   int
	SubstrPatterns   int
	FallbackPatterns int

	// HashCollisions counts suffix hash multipliers rejected by the MPH builder.
	HashCollisions int
	// SeedCollisions counts rejected placement seeds in the final MPH table.
	SeedCollisions uint64
}

// LookupStats describes one existence check. FallbackChecks counts individual
// fallback matchers evaluated before a hit or exhaustion.
type LookupStats struct {
	Matched        bool
	FallbackChecks int
}

// LinearIndexMatcher is an implementation of IndexMatcher.
type LinearIndexMatcher struct {
	count       uint32
	full        *FullMatcherGroup
	domain      *DomainMatcherGroup
	substr      *SubstrMatcherGroup
	regex       *SimpleMatcherGroup
	emptySubstr []uint32
}

func NewLinearIndexMatcher() *LinearIndexMatcher {
	return new(LinearIndexMatcher)
}

// Add implements IndexMatcher.Add.
func (g *LinearIndexMatcher) Add(matcher Matcher) uint32 {
	g.count++
	index := g.count

	switch matcher := matcher.(type) {
	case FullMatcher:
		if g.full == nil {
			g.full = NewFullMatcherGroup()
		}
		g.full.AddFullMatcher(matcher, index)
	case DomainMatcher:
		if g.domain == nil {
			g.domain = NewDomainMatcherGroup()
		}
		g.domain.AddDomainMatcher(matcher, index)
	case SubstrMatcher:
		// LastIndex cannot advance past an empty substring. Count each
		// registration once at LastIndex(input, ""), the end of the input.
		if matcher == "" {
			g.emptySubstr = append(g.emptySubstr, index)
			break
		}
		if g.substr == nil {
			g.substr = new(SubstrMatcherGroup)
		}
		g.substr.AddSubstrMatcher(matcher, index)
	default:
		if g.regex == nil {
			g.regex = new(SimpleMatcherGroup)
		}
		g.regex.AddMatcher(matcher, index)
	}

	return index
}

// Build implements IndexMatcher.Build.
func (*LinearIndexMatcher) Build() error {
	return nil
}

// BuildWithStats builds the index and reports its pattern counts on demand.
func (g *LinearIndexMatcher) BuildWithStats() (BuildStats, error) {
	stats := BuildStats{SubstrPatterns: len(g.emptySubstr)}
	if g.full != nil {
		for _, values := range g.full.matchers {
			stats.FullPatterns += len(values)
		}
	}
	if g.substr != nil {
		stats.SubstrPatterns += len(g.substr.patterns)
	}
	if g.regex != nil {
		stats.FallbackPatterns = len(g.regex.matchers)
	}
	// Avoid a separate traversal of the domain trie.
	stats.DomainPatterns = int(g.count) - stats.FullPatterns - stats.SubstrPatterns - stats.FallbackPatterns
	return stats, g.Build()
}

// Match implements IndexMatcher.Match.
func (g *LinearIndexMatcher) Match(input string) []uint32 {
	// Allocate capacity to prevent matches escaping to heap
	result := make([][]uint32, 0, 5)
	if g.full != nil {
		if matches := g.full.Match(input); len(matches) > 0 {
			result = append(result, matches)
		}
	}
	if g.domain != nil {
		if matches := g.domain.Match(input); len(matches) > 0 {
			result = append(result, matches)
		}
	}
	if g.substr != nil {
		if matches := g.substr.Match(input); len(matches) > 0 {
			result = append(result, matches)
		}
	}
	if len(g.emptySubstr) != 0 {
		result = append(result, g.emptySubstr)
	}
	if g.regex != nil {
		if matches := g.regex.Match(input); len(matches) > 0 {
			result = append(result, matches)
		}
	}
	return CompositeMatches(result)
}

// MatchAny implements IndexMatcher.MatchAny.
func (g *LinearIndexMatcher) MatchAny(input string) bool {
	if g.full != nil && g.full.MatchAny(input) {
		return true
	}
	if g.domain != nil && g.domain.MatchAny(input) {
		return true
	}
	if g.substr != nil && g.substr.MatchAny(input) {
		return true
	}
	return len(g.emptySubstr) != 0 || g.regex != nil && g.regex.MatchAny(input)
}

// Size implements IndexMatcher.Size.
func (g *LinearIndexMatcher) Size() uint32 {
	return g.count
}

// MatchAnyWithStats reports the same decision as MatchAny and its fallback cost.
func (g *LinearIndexMatcher) MatchAnyWithStats(input string) LookupStats {
	// Probe the original index path once, deferring fallback to the counted loop.
	index := *g
	index.regex = nil
	return lookupWithFallback(index.MatchAny(input), g.regex, input)
}

func lookupWithFallback(matched bool, fallback *SimpleMatcherGroup, input string) LookupStats {
	stats := LookupStats{Matched: matched}
	if !matched && fallback != nil {
		for _, entry := range fallback.matchers {
			stats.FallbackChecks++
			if entry.matcher.Match(input) {
				stats.Matched = true
				break
			}
		}
	}
	return stats
}
