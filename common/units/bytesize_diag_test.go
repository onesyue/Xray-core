package units_test

import (
	"testing"

	"github.com/xtls/xray-core/common/units"
)

func TestByteSizeParseBounds(t *testing.T) {
	const max = ^units.ByteSize(0)
	for _, tc := range []struct {
		name, input string
		want        units.ByteSize
	}{
		{"max", "18446744073709551615B", max},
		{"above float precision", "9007199254740993B", 9007199254740993},
		{"largest whole KiB", "18014398509481983KiB", max - 1023},
		{"fraction near limit", "15.9999999999999999999EB", max},
		{"fraction", " .125kib ", 128},
		{"digit separators", "+1_024.5B", 1024},
		{"overflow", "18446744073709551616B", 0},
		{"scaled overflow", "18014398509481984KB", 0},
		{"exabyte overflow", "16EiB", 0},
		{"negative", "-0.5MB", 0},
		{"zero", "0B", 0},
		{"malformed", "1__0B", 0},
		{"unknown unit", "1XB", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const initial = units.ByteSize(23)
			got := initial
			err := got.Parse(tc.input)
			if tc.want == 0 {
				if err == nil || got != initial {
					t.Fatalf("invalid input: size = %d, err = %v", got, err)
				}
			} else if err != nil || got != tc.want {
				t.Fatalf("size = %d, err = %v, want %d", got, err, tc.want)
			}
		})
	}
}

func TestSummarizeByteSizes(t *testing.T) {
	inputs := []string{"18446744073709551615B", " .5MiB ", "-1B", "16EB", "0B", "1XB"}
	want := units.ByteSizeSummary{Valid: 2, InvalidSize: 3, InvalidUnit: 1}
	if got := units.SummarizeByteSizes(inputs); got != want {
		t.Fatalf("summary = %+v, want %+v", got, want)
	}
	if got := units.SummarizeByteSizes(nil); got != (units.ByteSizeSummary{}) {
		t.Fatalf("empty summary = %+v", got)
	}
}
