package utils_test

import (
	"math"
	"net/http"
	"testing"

	"github.com/xtls/xray-core/common/utils"
)

func TestH2Padding(t *testing.T) {
	for _, tc := range []struct {
		name    string
		request int64
		length  int
		valid   bool
	}{
		{"负数", -1, 0, false},
		{"零", 0, 0, true},
		{"最小正数", 1, 1, true},
		{"常规下界", 100, 124, true},
		{"常规上界", 1000, 1249, true},
		{"超出请求头预算", http.DefaultMaxHeaderBytes + 1, 0, false},
		{"极大正数", math.MaxInt64, 0, false},
		{"极小负数", math.MinInt64, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := utils.SummarizeH2Padding(tc.request)
			if s.ExpectedLen != tc.request || s.Valid != tc.valid || s.ActualLen != tc.length {
				t.Fatalf("填充摘要不符，得到 %+v", s)
			}
			padding := utils.H2Base62Pad(tc.request)
			if len(padding) != tc.length {
				t.Fatalf("填充长度为 %d，预期为 %d", len(padding), tc.length)
			}
			for _, c := range padding {
				if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z') {
					t.Fatal("填充包含非字母数字字符")
				}
			}
		})
	}
	if !utils.SummarizeH2Padding(http.DefaultMaxHeaderBytes).Valid || utils.SummarizeH2Padding(int32(math.MaxInt32)).Valid {
		t.Fatal("请求头预算边界错误")
	}
}
