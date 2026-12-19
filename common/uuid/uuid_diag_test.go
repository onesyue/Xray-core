package uuid_test

import (
	"strings"
	"testing"

	"github.com/xtls/xray-core/common/uuid"
)

func TestParseStringForms(t *testing.T) {
	const compact = "2418d087648d499086e819dca1d006d3"
	const canonical = "2418d087-648d-4990-86e8-19dca1d006d3"
	got, err := uuid.ParseString(strings.ToUpper(compact))
	if err != nil || got.String() != canonical {
		t.Fatal("uppercase compact UUID did not round-trip")
	}
	if _, err := uuid.ParseString(compact[:30]); err != nil {
		t.Fatal("30-byte short ID rejected")
	}
	for _, tc := range []struct{ name, input string }{
		{"empty", ""},
		{"31 bytes", compact[:31]},
		{"leading separator", "-" + compact},
		{"partial separators", compact[:8] + "-" + compact[8:]},
		{"trailing data", compact + "abcd"},
		{"misplaced separator", "2418d08-7648d-4990-86e8-19dca1d006d3"},
		{"invalid last digit", canonical[:35] + "z"},
		{"too long", canonical + "x"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := uuid.ParseString(tc.input)
			if err == nil || got != (uuid.UUID{}) {
				t.Fatal("malformed input must fail with a zero UUID")
			}
			if tc.input != "" && strings.Contains(err.Error(), tc.input) {
				t.Fatal("error contains the input")
			}
		})
	}
}
