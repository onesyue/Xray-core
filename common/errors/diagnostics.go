package errors

// ChainSummary describes the shape of an error tree without retaining errors
// or formatting their messages. Depth starts at one. Shared branches count
// once per occurrence.
type ChainSummary struct {
	Nodes     int
	Leaves    int
	MaxDepth  int
	Truncated bool
}

// SummarizeChain follows single wrappers, joined errors and Combine results.
// At most 64 entries are examined, including nil children of malformed joins.
// This bounds both depth and work even for cycles and non-comparable errors.
func SummarizeChain(err error) ChainSummary {
	var summary ChainSummary
	remaining := 64
	var visit func(error, int)
	visit = func(err error, depth int) {
		if remaining == 0 {
			summary.Truncated = true
			return
		}
		remaining--
		if nilError(err) {
			return
		}
		summary.Nodes++
		summary.MaxDepth = max(summary.MaxDepth, depth)
		before := summary.Nodes
		var children []error
		switch e := err.(type) {
		case multiError:
			children = e
		case interface{ Unwrap() []error }:
			children = e.Unwrap()
		case hasInnerError:
			if child := e.Unwrap(); child != nil {
				visit(child, depth+1)
			}
		}
		for _, child := range children {
			visit(child, depth+1)
			if summary.Truncated {
				return
			}
		}
		if summary.Nodes == before && !summary.Truncated {
			summary.Leaves++
		}
	}
	visit(err, 1)
	return summary
}
