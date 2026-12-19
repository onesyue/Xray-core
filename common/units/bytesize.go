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

// SizeParts describes the displayed value and whether it loses precision.
type SizeParts struct {
	Value   string
	Unit    string
	Rounded bool
}

// Parts splits the default display into its number and unit. Zero has no unit.
func (b ByteSize) Parts() SizeParts {
	unit, scale := "B", ByteSize(1)
	switch {
	case b == 0:
		return SizeParts{Value: "0"}
	case b >= EB:
		unit, scale = "EB", EB
	case b >= PB:
		unit, scale = "PB", PB
	case b >= TB:
		unit, scale = "TB", TB
	case b >= GB:
		unit, scale = "GB", GB
	case b >= MB:
		unit, scale = "MB", MB
	case b >= KB:
		unit, scale = "KB", KB
	}
	// For binary units, b/scale has at most two decimal places exactly
	// when b is a multiple of scale/4 (100 = 4 * 25).
	return SizeParts{
		Value:   strconv.FormatFloat(float64(b)/float64(scale), 'f', 2, 64),
		Unit:    unit,
		Rounded: scale > 1 && b%(scale/4) != 0,
	}
}

func (b ByteSize) String() string {
	parts := b.Parts()
	return parts.Value + parts.Unit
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
