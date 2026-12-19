package utils

import (
	"math/rand/v2"
	"net/http"
)

const (
	// 8 ÷ (397/62)
	h2packCorrectionFactor = 1.2493702770780857
	base62Chars            = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
)

// H2PaddingSummary reports the requested wire length and the number of
// base62 characters to generate, without allocating padding or drawing randomness.
type H2PaddingSummary struct {
	ExpectedLen int64
	ActualLen   int
	Valid       bool
}

// SummarizeH2Padding limits a single padding field to the default HTTP header
// budget before scaling, so even extreme inputs are safe on 32-bit platforms.
func SummarizeH2Padding[T int32 | int64 | int](expectedLen T) H2PaddingSummary {
	s := H2PaddingSummary{ExpectedLen: int64(expectedLen)}
	if expectedLen < 0 || expectedLen > http.DefaultMaxHeaderBytes {
		return s
	}
	s.Valid = true
	s.ActualLen = int(float64(expectedLen) * h2packCorrectionFactor)
	return s
}

// H2Base62Pad generates a base62 padding string for HTTP/2 header
// The total len will be slightly longer than the input to match the length after h2(h3 also) header huffman encoding
// Invalid requests produce no padding.
func H2Base62Pad[T int32 | int64 | int](expectedLen T) string {
	actualLen := SummarizeH2Padding(expectedLen).ActualLen
	result := make([]byte, actualLen)
	for i := range actualLen {
		result[i] = base62Chars[rand.N(len(base62Chars))]
	}
	return string(result)
}
