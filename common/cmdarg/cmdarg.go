package cmdarg

import "strings"

// Arg is used by flag to accept multiple argument.
type Arg []string

func (c *Arg) String() string {
	return strings.Join([]string(*c), " ")
}

// Set preserves every occurrence, including explicit empty and repeated values.
func (c *Arg) Set(value string) error {
	*c = append(*c, value)
	return nil
}

// ArgSnapshot contains counts only. Empty values participate in both the
// distinct and duplicate counts, just like any other value.
type ArgSnapshot struct {
	Total      int
	Empty      int
	Distinct   int
	Duplicates int
}

// Snapshot summarizes the parsed arguments without retaining their contents.
// Values are compared exactly, without trimming or case folding.
func (c Arg) Snapshot() ArgSnapshot {
	s := ArgSnapshot{Total: len(c)}
	seen := make(map[string]struct{}, len(c))
	for _, value := range c {
		if value == "" {
			s.Empty++
		}
		seen[value] = struct{}{}
	}
	s.Distinct = len(seen)
	s.Duplicates = s.Total - s.Distinct
	return s
}
