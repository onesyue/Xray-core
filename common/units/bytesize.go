package units

import (
	"errors"
	"strconv"
	"strings"
	"unicode"
)

var (
	errInvalidSize = errors.New("invalid size")
	errInvalidUnit = errors.New("invalid or unsupported unit")
)

// ByteSize is the size of bytes
type ByteSize uint64

const (
	_ = iota
	// KB = 1KB
	KB ByteSize = 1 << (10 * iota)
	// MB = 1MB
	MB
	// GB = 1GB
	GB
	// TB = 1TB
	TB
	// PB = 1PB
	PB
	// EB = 1EB
	EB
)

func (b ByteSize) String() string {
	unit := ""
	value := float64(0)
	switch {
	case b == 0:
		return "0"
	case b < KB:
		unit = "B"
		value = float64(b)
	case b < MB:
		unit = "KB"
		value = float64(b) / float64(KB)
	case b < GB:
		unit = "MB"
		value = float64(b) / float64(MB)
	case b < TB:
		unit = "GB"
		value = float64(b) / float64(GB)
	case b < PB:
		unit = "TB"
		value = float64(b) / float64(TB)
	case b < EB:
		unit = "PB"
		value = float64(b) / float64(PB)
	default:
		unit = "EB"
		value = float64(b) / float64(EB)
	}
	result := strconv.FormatFloat(value, 'f', 2, 64)
	result = strings.TrimSuffix(result, ".0")
	return result + unit
}

// Parse parses a positive size, truncating fractional bytes. On error b is unchanged.
func (b *ByteSize) Parse(s string) error {
	s = strings.TrimSpace(s)
	s = strings.ToUpper(s)
	i := strings.IndexFunc(s, unicode.IsLetter)
	if i == -1 {
		return errInvalidUnit
	}

	bytesString, multiple := s[:i], s[i:]
	// Keep the existing decimal syntax, but don't round the byte count through float64.
	if n, err := strconv.ParseFloat(bytesString, 64); err != nil || n <= 0 {
		return errInvalidSize
	}
	var unit ByteSize
	switch multiple {
	case "B":
		unit = 1
	case "K", "KB", "KIB":
		unit = KB
	case "M", "MB", "MIB":
		unit = MB
	case "G", "GB", "GIB":
		unit = GB
	case "T", "TB", "TIB":
		unit = TB
	case "P", "PB", "PIB":
		unit = PB
	case "E", "EB", "EIB":
		unit = EB
	default:
		return errInvalidUnit
	}

	number := strings.ReplaceAll(strings.TrimPrefix(bytesString, "+"), "_", "")
	whole, fraction, _ := strings.Cut(number, ".")
	if whole == "" {
		whole = "0"
	}
	n, err := strconv.ParseUint(whole, 10, 64)
	if err != nil || ByteSize(n) > ^ByteSize(0)/unit {
		return errInvalidSize
	}

	// Scale fractional digits from right to left, carrying only whole bytes.
	// The numerator stays below 10*EB, and the carry is always less than unit.
	var carry ByteSize
	for j := len(fraction) - 1; j >= 0; j-- {
		carry = (ByteSize(fraction[j]-'0')*unit + carry) / 10
	}
	// Each unit divides 2^64, so the checked whole part leaves room for the carry.
	*b = ByteSize(n)*unit + carry
	return nil
}

// ByteSizeSummary counts validation results without retaining sizes or inputs.
type ByteSizeSummary struct {
	Valid       int
	InvalidSize int
	InvalidUnit int
}

// SummarizeByteSizes validates each input with ByteSize.Parse.
func SummarizeByteSizes(inputs []string) ByteSizeSummary {
	var summary ByteSizeSummary
	for _, input := range inputs {
		var size ByteSize
		switch size.Parse(input) {
		case nil:
			summary.Valid++
		case errInvalidUnit:
			summary.InvalidUnit++
		default:
			summary.InvalidSize++
		}
	}
	return summary
}
