package units_test

import (
	"math"
	"strings"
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

func TestByteSizeParts(t *testing.T) {
	for _, tc := range []struct {
		name string
		size units.ByteSize
		want units.SizeParts
	}{
		{"zero", 0, units.SizeParts{Value: "0"}},
		{"bytes", 1023, units.SizeParts{Value: "1023.00", Unit: "B"}},
		{"quarter", 1280, units.SizeParts{Value: "1.25", Unit: "KB"}},
		{"rounded down", units.KB + 1, units.SizeParts{Value: "1.00", Unit: "KB", Rounded: true}},
		{"rounded up", units.GB - 1, units.SizeParts{Value: "1024.00", Unit: "MB", Rounded: true}},
		{"maximum", math.MaxUint64, units.SizeParts{Value: "16.00", Unit: "EB", Rounded: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := tc.size.Parts()
			if got != tc.want || got.Value+got.Unit != tc.size.String() {
				t.Fatalf("格式化结果为 %+v，期望 %+v", got, tc.want)
			}
		})
	}
}

func TestParseByteSizeBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name, input string
		want        units.ByteSize
	}{
		{"largest", "18446744073709551615B", math.MaxUint64},
		{"above float precision", "9007199254740993B", 9007199254740993},
		{"fractional maximum", "18014398509481983.9999KiB", math.MaxUint64},
		{"near sixteen EB", "15.9999999999999999999EB", math.MaxUint64},
		{"fractional EB", "0.1EB", 115292150460684697},
		{"truncated fraction", "1.99999999999999999B", 1},
		{"leading dot", ".5k", 512},
		{"mixed case", " +1_024.5_0MiB ", 1024*units.MB + units.MB/2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var size units.ByteSize
			if err := size.Parse(tc.input); err != nil || size != tc.want {
				t.Fatalf("解析结果为 %d 字节，期望 %d 字节，错误为 %v", size, tc.want, err)
			}
		})
	}
}

func TestParseByteSizeFailurePreservesValue(t *testing.T) {
	for _, tc := range []struct{ name, input string }{
		{"empty", ""}, {"no unit", "1"}, {"no number", "KB"},
		{"zero", "0B"}, {"negative", "-1MB"}, {"invalid unit", "1Ki"},
		{"invalid fraction", "1.2.3K"}, {"bad separator", "1__2B"},
		{"space before unit", "1 MiB"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			size := units.ByteSize(42)
			if err := size.Parse(tc.input); err == nil || size != 42 {
				t.Fatal("无效输入应返回错误并保留原值")
			}
		})
	}
}

func TestParseByteSizeOverflow(t *testing.T) {
	for _, tc := range []struct{ name, input string }{
		{"byte overflow", "18446744073709551616B"},
		{"KB overflow", "18014398509481984KiB"},
		{"EB overflow", "16EB"},
		{"very large", strings.Repeat("9", 400) + "B"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			size := units.ByteSize(42)
			if err := size.Parse(tc.input); err != units.ErrSizeOverflow || size != 42 {
				t.Fatal("溢出时应返回范围错误并保留原值")
			}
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
