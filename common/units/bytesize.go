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

// String formats a size for display, rounding to two decimal places.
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
	// Rounding up to 16 EB would produce a size outside the uint64 range.
	if unit == "EB" && result == "16.00" {
		return strconv.FormatUint(uint64(b), 10) + "B"
	}
	return result + unit
}

// Parse accepts the zero display "0" or a positive size with a unit.
// It truncates fractional bytes after checking the range [1, 2^64-1].
func (b *ByteSize) Parse(s string) error {
	s = strings.TrimSpace(s)
	if s == "0" {
		*b = 0
		return nil
	}
	s = strings.ToUpper(s)
	i := strings.IndexFunc(s, unicode.IsLetter)
	if i == -1 {
		return errInvalidUnit
	}

	var unit ByteSize
	switch s[i:] {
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

	// Keep the existing decimal syntax (including digit separators), but
	// never use the rounded floating-point value to compute a byte count.
	if _, err := strconv.ParseFloat(s[:i], 64); err != nil {
		return errInvalidSize
	}
	number := strings.ReplaceAll(strings.TrimPrefix(s[:i], "+"), "_", "")
	whole, fraction, _ := strings.Cut(number, ".")
	if whole == "" {
		whole = "0"
	}
	const maxSize = ^ByteSize(0)
	n, err := strconv.ParseUint(whole, 10, 64)
	if err != nil || ByteSize(n) > maxSize/unit {
		return errInvalidSize
	}

	// Multiply the fraction by the unit from right to left. Each step is
	// below 10*EB and the final carry is strictly smaller than the unit.
	var carry ByteSize
	var remainder bool
	for j := len(fraction) - 1; j >= 0; j-- {
		scaled := ByteSize(fraction[j]-'0')*unit + carry
		remainder = remainder || scaled%10 != 0
		carry = scaled / 10
	}
	// All units divide 2^64, so the checked whole part leaves room for carry.
	size := ByteSize(n)*unit + carry
	if size == 0 || (size == maxSize && remainder) {
		return errInvalidSize
	}
	*b = size
	return nil
}
