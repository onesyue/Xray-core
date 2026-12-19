package units

import (
	"errors"
	"math"
	"strconv"
	"strings"
	"unicode"
)

var (
	errInvalidSize = errors.New("字节数无效")
	errInvalidUnit = errors.New("字节单位无效或不受支持")
	// ErrSizeOverflow indicates a byte count that cannot fit in a ByteSize.
	ErrSizeOverflow = errors.New("字节数超出范围")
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

// Parse accepts a positive size and truncates fractional bytes. On error
// the receiver is unchanged.
func (b *ByteSize) Parse(s string) error {
	s = strings.TrimSpace(s)
	s = strings.ToUpper(s)
	i := strings.IndexFunc(s, unicode.IsLetter)
	if i == -1 {
		return errInvalidUnit
	}

	number, multiple := s[:i], s[i:]
	// Keep the accepted syntax (including a leading + and digit separators).
	// The rounded float is unsuitable for the actual byte calculation.
	value, err := strconv.ParseFloat(number, 64)
	if errors.Is(err, strconv.ErrRange) && value > 0 {
		return ErrSizeOverflow
	}
	if err != nil || value <= 0 {
		return errInvalidSize
	}
	var scale ByteSize
	switch multiple {
	case "B":
		scale = 1
	case "K", "KB", "KIB":
		scale = KB
	case "M", "MB", "MIB":
		scale = MB
	case "G", "GB", "GIB":
		scale = GB
	case "T", "TB", "TIB":
		scale = TB
	case "P", "PB", "PIB":
		scale = PB
	case "E", "EB", "EIB":
		scale = EB
	default:
		return errInvalidUnit
	}

	number = strings.ReplaceAll(strings.TrimPrefix(number, "+"), "_", "")
	whole, fraction, _ := strings.Cut(number, ".")
	var n uint64
	if whole != "" {
		n, err = strconv.ParseUint(whole, 10, 64)
		if err != nil || n > math.MaxUint64/uint64(scale) {
			return ErrSizeOverflow
		}
	}

	// Multiply the decimal fraction from right to left, keeping only the
	// carry. It stays below scale, so even 10*EB fits in uint64.
	var carry ByteSize
	for i := len(fraction) - 1; i >= 0; i-- {
		carry = (ByteSize(fraction[i]-'0')*scale + carry) / 10
	}
	// All scales divide 2^64, so the checked product has room for the carry.
	*b = ByteSize(n)*scale + carry
	return nil
}
