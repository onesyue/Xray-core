package strmatcher

import (
	"container/list"
	"slices"
)

const (
	acValidCharCount = 39 // aA-zZ (26), 0-9 (10), - (1), . (1), escape (1)
	acMatchTypeCount = 3  // Full, Domain and Substr
)

type acEdge byte

const (
	acTrieEdge acEdge = 1
	acFailEdge acEdge = 0
)

type acNode struct {
	next  [acValidCharCount]uint32 // EdgeIdx -> Next NodeIdx (Next trie node or fail node)
	edge  [acValidCharCount]acEdge // EdgeIdx -> Trie Edge / Fail Edge
	fail  uint32                   // NodeIdx of *next matched* Substr Pattern on its fail path
	match uint32                   // MatchIdx of matchers registered on this node, 0 indicates no match
} // Sizeof acNode: (4+1)*acValidCharCount + <padding> + 4 + 4

type acValue [acMatchTypeCount][]uint32 // MatcherType -> Registered Matcher Values

// ACAutomatonMatcherGroup is an implementation of MatcherGroup.
// It uses an AC Automata to provide support for Full, Domain and Substr matcher. Trie node is char based.
//
// ASCII letters are case-insensitive. Other bytes, including UTF-8, match exactly.
type ACAutomatonMatcherGroup struct {
	nodes    []acNode  // NodeIdx -> acNode
	values   []acValue // MatchIdx -> acValue
	hasEmpty bool      // values[0] holds empty patterns, never a failure target
}

func NewACAutomatonMatcherGroup() *ACAutomatonMatcherGroup {
	ac := new(ACAutomatonMatcherGroup)
	ac.addNode()       // Create root node (NodeIdx 0)
	ac.addMatchEntry() // Create sentinel match entry (MatchIdx 0)
	return ac
}

// AddFullMatcher implements MatcherGroupForFull.AddFullMatcher.
func (ac *ACAutomatonMatcherGroup) AddFullMatcher(matcher FullMatcher, value uint32) {
	ac.addPattern(matcher.Pattern(), matcher.Type(), value)
}

// AddDomainMatcher implements MatcherGroupForDomain.AddDomainMatcher.
func (ac *ACAutomatonMatcherGroup) AddDomainMatcher(matcher DomainMatcher, value uint32) {
	ac.addPattern(matcher.Pattern(), matcher.Type(), value)
}

// AddSubstrMatcher implements MatcherGroupForSubstr.AddSubstrMatcher.
func (ac *ACAutomatonMatcherGroup) AddSubstrMatcher(matcher SubstrMatcher, value uint32) {
	ac.addPattern(matcher.Pattern(), matcher.Type(), value)
}

func (ac *ACAutomatonMatcherGroup) addPattern(pattern string, matcherType Type, value uint32) {
	var nodeIdx uint32
	for i := len(pattern) - 1; i >= 0; i-- {
		edgeIdx := acCharset[pattern[i]]
		if edgeIdx == 0 {
			hi, lo := acEscape(pattern[i])
			nodeIdx = ac.addEdge(nodeIdx, hi)
			nodeIdx = ac.addEdge(nodeIdx, lo)
		}
		nodeIdx = ac.addEdge(nodeIdx, edgeIdx)
	}
	node := &ac.nodes[nodeIdx]
	if nodeIdx == 0 {
		ac.hasEmpty = true
	} else if node.match == 0 { // Add new match entry
		node.match = ac.addMatchEntry()
	}
	ac.values[node.match][matcherType] = append(ac.values[node.match][matcherType], value)
}

// In traversal order, bytes outside the domain alphabet use two nonzero
// nibbles followed by edge zero. A match ending in zero must therefore
// include both nibbles. Only inspect matches at complete byte boundaries.
func acEscape(c byte) (int, int) {
	return 1 + int(c>>4), 1 + int(c&15)
}

func (ac *ACAutomatonMatcherGroup) addEdge(idx uint32, edge int) uint32 {
	if ac.nodes[idx].edge[edge] == acTrieEdge {
		return ac.nodes[idx].next[edge]
	}
	// A previous Build may have filled in a fail edge.
	next := ac.addNode()
	ac.nodes[idx].next[edge] = next
	ac.nodes[idx].edge[edge] = acTrieEdge
	return next
}

func (ac *ACAutomatonMatcherGroup) advance(node *acNode, c byte, full acEdge) (*acNode, acEdge) {
	edge := acCharset[c]
	if edge == 0 {
		hi, lo := acEscape(c)
		full &= node.edge[hi]
		node = &ac.nodes[node.next[hi]]
		full &= node.edge[lo]
		node = &ac.nodes[node.next[lo]]
	}
	return &ac.nodes[node.next[edge]], full & node.edge[edge]
}

// Stats counts registered patterns, including duplicates and empty patterns.
// It can run alongside lookups after Build and does not retain pattern data.
func (ac *ACAutomatonMatcherGroup) Stats() BuildStats {
	var stats BuildStats
	if ac != nil {
		for i := range ac.values {
			stats.FullPatterns += len(ac.values[i][Full])
			stats.DomainPatterns += len(ac.values[i][Domain])
			stats.SubstrPatterns += len(ac.values[i][Substr])
		}
	}
	return stats
}

func (ac *ACAutomatonMatcherGroup) addNode() uint32 {
	ac.nodes = append(ac.nodes, acNode{})
	return uint32(len(ac.nodes) - 1)
}

func (ac *ACAutomatonMatcherGroup) addMatchEntry() uint32 {
	ac.values = append(ac.values, acValue{})
	return uint32(len(ac.values) - 1)
}

func (ac *ACAutomatonMatcherGroup) Build() error {
	fail := make([]uint32, len(ac.nodes))
	queue := list.New()
	for edgeIdx := 0; edgeIdx < acValidCharCount; edgeIdx++ {
		if nextIdx := ac.nodes[0].next[edgeIdx]; nextIdx != 0 {
			queue.PushBack(nextIdx)
		}
	}
	for {
		front := queue.Front()
		if front == nil {
			break
		}
		queue.Remove(front)
		nodeIdx := front.Value.(uint32)
		node := &ac.nodes[nodeIdx]           // Current node
		failNode := &ac.nodes[fail[nodeIdx]] // Fail node of currrent node
		for edgeIdx := 0; edgeIdx < acValidCharCount; edgeIdx++ {
			nodeIdx := node.next[edgeIdx]     // Next node through trie edge
			failIdx := failNode.next[edgeIdx] // Next node through fail edge
			if node.edge[edgeIdx] == acTrieEdge {
				queue.PushBack(nodeIdx)
				fail[nodeIdx] = failIdx
				if match := ac.nodes[failIdx].match; match != 0 && len(ac.values[match][Substr]) > 0 { // Fail node is a Substr match node
					ac.nodes[nodeIdx].fail = failIdx
				} else { // Use path compression to reduce fail path to only contain match nodes
					ac.nodes[nodeIdx].fail = ac.nodes[failIdx].fail
				}
			} else { // Add new fail edge
				node.next[edgeIdx] = failIdx
				node.edge[edgeIdx] = acFailEdge
			}
		}
	}
	return nil
}

// Match implements MatcherGroup.Match.
func (ac *ACAutomatonMatcherGroup) Match(input string) []uint32 {
	return ac.match(input, false)
}

func (ac *ACAutomatonMatcherGroup) match(input string, indexOrder bool) []uint32 {
	suffixMatches := make([][]uint32, 0, 5)
	substrMatches := make([][]uint32, 0, 5)
	fullMatch := acTrieEdge // A single fail edge clears the exact-match flag.
	node := &ac.nodes[0]    // start from root node.
	if ac.hasEmpty {
		empty := &ac.values[0]
		// The rightmost occurrence of an empty substring is at the end.
		if len(empty[Substr]) != 0 {
			substrMatches = append(substrMatches, empty[Substr])
		}
		if len(empty[Domain]) != 0 && DomainMatcher("").Match(input) {
			suffixMatches = append(suffixMatches, empty[Domain])
		}
		if input == "" && len(empty[Full]) != 0 {
			suffixMatches = append(suffixMatches, empty[Full])
		}
	}
	// 1. the match string is all through trie edge. FULL MATCH or DOMAIN
	// 2. the match string is through a fail edge. NOT FULL MATCH
	// 2.1 Through a fail edge, but there exists a valid node. SUBSTR
	for i := len(input) - 1; i >= 0; i-- {
		node, fullMatch = ac.advance(node, input[i], fullMatch)
		start := len(substrMatches)
		if node.match != 0 {
			values := &ac.values[node.match]
			if len(values[Substr]) > 0 {
				substrMatches = append(substrMatches, values[Substr])
			}
			// Check the preceding label boundary without consuming a synthetic dot.
			if fullMatch == acTrieEdge && len(values[Domain]) > 0 && (i == 0 || input[i-1] == '.') {
				suffixMatches = append(suffixMatches, values[Domain])
			}
		}
		if node.fail != 0 {
			// Every compressed fail link is a shorter substring at this position.
			for failIdx := node.fail; failIdx != 0; {
				failNode := &ac.nodes[failIdx]
				substrMatches = append(substrMatches, ac.values[failNode.match][Substr])
				failIdx = failNode.fail
			}
			tied := substrMatches[start:]
			if indexOrder && len(tied) > 1 {
				// Only indexes encode insertion order. Never sort shared values.
				indices := CompositeMatches(tied)
				slices.Sort(indices)
				substrMatches = append(substrMatches[:start], indices)
			} else {
				// Cancel the final reversal within one position.
				slices.Reverse(tied)
			}
		}
	}
	// Exact full matches take highest priority.
	if fullMatch == acTrieEdge && node.match != 0 {
		values := &ac.values[node.match]
		if len(values[Full]) > 0 {
			suffixMatches = append(suffixMatches, values[Full])
		}
	}
	if len(substrMatches) == 0 {
		return CompositeMatchesReverse(suffixMatches)
	}
	return CompositeMatchesReverse(append(substrMatches, suffixMatches...))
}

// MatchAny implements MatcherGroup.MatchAny.
func (ac *ACAutomatonMatcherGroup) MatchAny(input string) bool {
	if ac.hasEmpty {
		empty := &ac.values[0]
		if len(empty[Substr]) != 0 || (input == "" && len(empty[Full]) != 0) ||
			(len(empty[Domain]) != 0 && DomainMatcher("").Match(input)) {
			return true
		}
	}
	fullMatch := acTrieEdge
	node := &ac.nodes[0]
	for i := len(input) - 1; i >= 0; i-- {
		node, fullMatch = ac.advance(node, input[i], fullMatch)
		if node.fail != 0 { // There is a match on this node's fail path
			return true
		}
		if node.match != 0 { // There is a match on this node
			values := &ac.values[node.match]
			if len(values[Substr]) > 0 { // Substr match succeeds unconditionally
				return true
			}
			if fullMatch == acTrieEdge && len(values[Domain]) > 0 && (i == 0 || input[i-1] == '.') {
				return true
			}
		}
	}
	return fullMatch == acTrieEdge && node.match != 0
}

// Letter-Digit-Hyphen (LDH) subset (https://tools.ietf.org/html/rfc952):
//   - Letters A to Z (no distinction is made between uppercase and lowercase)
//   - Digits 0 to 9
//   - Hyphens(-) and Periods(.)
var acCharset = [256]int{
	'A': 1,
	'a': 1,
	'B': 2,
	'b': 2,
	'C': 3,
	'c': 3,
	'D': 4,
	'd': 4,
	'E': 5,
	'e': 5,
	'F': 6,
	'f': 6,
	'G': 7,
	'g': 7,
	'H': 8,
	'h': 8,
	'I': 9,
	'i': 9,
	'J': 10,
	'j': 10,
	'K': 11,
	'k': 11,
	'L': 12,
	'l': 12,
	'M': 13,
	'm': 13,
	'N': 14,
	'n': 14,
	'O': 15,
	'o': 15,
	'P': 16,
	'p': 16,
	'Q': 17,
	'q': 17,
	'R': 18,
	'r': 18,
	'S': 19,
	's': 19,
	'T': 20,
	't': 20,
	'U': 21,
	'u': 21,
	'V': 22,
	'v': 22,
	'W': 23,
	'w': 23,
	'X': 24,
	'x': 24,
	'Y': 25,
	'y': 25,
	'Z': 26,
	'z': 26,
	'-': 27,
	'.': 28,
	'0': 29,
	'1': 30,
	'2': 31,
	'3': 32,
	'4': 33,
	'5': 34,
	'6': 35,
	'7': 36,
	'8': 37,
	'9': 38,
}
