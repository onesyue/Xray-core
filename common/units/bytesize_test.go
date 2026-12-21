package units_test

import (
	"testing"

	"github.com/xtls/xray-core/common/units"
)

func TestByteSizes(t *testing.T) {
	size := units.ByteSize(0)
	assertSizeString(t, size, "0")
	size++
	assertSizeValue(
		t,
		assertSizeString(t, size, "1.00B"),
		size,
	)
	size <<= 10
	assertSizeValue(
		t,
		assertSizeString(t, size, "1.00KB"),
		size,
	)
	size <<= 10
	assertSizeValue(
		t,
		assertSizeString(t, size, "1.00MB"),
		size,
	)
	size <<= 10
	assertSizeValue(
		t,
		assertSizeString(t, size, "1.00GB"),
		size,
	)
	size <<= 10
	assertSizeValue(
		t,
		assertSizeString(t, size, "1.00TB"),
		size,
	)
	size <<= 10
	assertSizeValue(
		t,
		assertSizeString(t, size, "1.00PB"),
		size,
	)
	size <<= 10
	assertSizeValue(
		t,
		assertSizeString(t, size, "1.00EB"),
		size,
	)
}

func TestByteSizeParseBoundaries(t *testing.T) {
	const maxSize = ^units.ByteSize(0)
	for _, tc := range []struct {
		name, input string
		want        units.ByteSize
	}{
		{"zero display", " 0 ", 0},
		{"leading dot", ".5k", 512},
		{"trailing dot", "1.M", units.MB},
		{"signed and separated", " +1_024.5kiB ", units.MB + 512},
		{"truncate fractional bytes", "1.1KB", 1126},
		{"one byte", "0.0009765625KiB", 1},
		{"just below next byte", "1.999999999999999999B", 1},
		{"beyond float precision", "9007199254740993B", 1<<53 + 1},
		{"largest whole KiB", "18014398509481983KiB", maxSize - 1023},
		{"largest whole EiB", "15EiB", 15 * units.EB},
		{"large fraction", "15.999999999999999999EB", maxSize - 1},
		{"maximum bytes", "18446744073709551615B", maxSize},
		{"maximum with fraction", "18014398509481983.9990234375KB", maxSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			size := units.ByteSize(42)
			if err := size.Parse(tc.input); err != nil || size != tc.want {
				t.Fatalf("Parse(%q) = %d, %v, want %d", tc.input, size, err, tc.want)
			}
		})
	}
}

func TestByteSizeParseInvalid(t *testing.T) {
	for _, tc := range []struct {
		name, input string
	}{
		{"empty", ""},
		{"no unit", "1"},
		{"no number", "KiB"},
		{"unknown unit", "2XB"},
		{"trailing data", "2GB!"},
		{"space before unit", "4 KB"},
		{"negative", "-2B"},
		{"zero with unit", "0B"},
		{"multiple dots", "1.2.3B"},
		{"bad separator", "1__2KB"},
		{"exponent", "1e3KB"},
		{"NaN", "NaNB"},
		{"infinity", "+InfB"},
		{"fraction below byte", "0.9B"},
		{"just below one byte", "0.000976562499999999999KB"},
		{"above maximum by fraction", "18446744073709551615.1B"},
		{"byte overflow", "18446744073709551616B"},
		{"scaled overflow", "18014398509481984KB"},
		{"exabyte overflow", "16EB"},
		{"large decimal", "9999999999999999999999999999999999999TB"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			size := units.ByteSize(42)
			if err := size.Parse(tc.input); err == nil || size != 42 {
				t.Fatalf("Parse(%q) = %d, %v, want unchanged size and an error", tc.input, size, err)
			}
		})
	}
}

func TestByteSizeStringRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name string
		size units.ByteSize
	}{
		{"zero", 0},
		{"below kilobyte", units.KB - 1},
		{"fractional unit", units.MB + units.MB/4},
		{"half exabyte", units.EB / 2},
		{"maximum", ^units.ByteSize(0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertSizeValue(t, tc.size.String(), tc.size)
		})
	}
}

func assertSizeValue(t *testing.T, size string, expected units.ByteSize) {
	actual := units.ByteSize(0)
	err := actual.Parse(size)
	if err != nil {
		t.Error(err)
	}
	if actual != expected {
		t.Errorf("expect %s, but got %s", expected, actual)
	}
}

func assertSizeString(t *testing.T, size units.ByteSize, expected string) string {
	actual := size.String()
	if actual != expected {
		t.Errorf("expect %s, but got %s", expected, actual)
	}
	return expected
}
