package uuid_test

import (
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/xtls/xray-core/common"
	. "github.com/xtls/xray-core/common/uuid"
)

func TestParseBytes(t *testing.T) {
	str := "2418d087-648d-4990-86e8-19dca1d006d3"
	bytes := []byte{0x24, 0x18, 0xd0, 0x87, 0x64, 0x8d, 0x49, 0x90, 0x86, 0xe8, 0x19, 0xdc, 0xa1, 0xd0, 0x06, 0xd3}

	uuid, err := ParseBytes(bytes)
	common.Must(err)
	if diff := cmp.Diff(uuid.String(), str); diff != "" {
		t.Error(diff)
	}

	_, err = ParseBytes([]byte{1, 3, 2, 4})
	if err == nil {
		t.Fatal("Expect error but nil")
	}
}

func TestRejectMalformedUUID(t *testing.T) {
	const compact = "2418d087648d499086e819dca1d006d3"
	for _, tc := range []struct {
		name, input string
		want        error
	}{
		{"empty", "", ErrInvalidLength},
		{"short", compact[:31], ErrInvalidLength},
		{"leading separator", "-" + compact, ErrInvalidFormat},
		{"trailing data", compact + "abcd", ErrInvalidFormat},
		{"trailing separator", compact + "-", ErrInvalidFormat},
		{"double separator", compact[:8] + "--" + compact[8:], ErrInvalidFormat},
		{"truncated group", "2418d087-648d-4990-86e8-19dca1d006d", ErrInvalidFormat},
		{"invalid last digit", compact[:31] + "!", ErrInvalidHex},
		{"too long", strings.Repeat("x", 37), ErrInvalidLength},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			id, err := ParseString(tc.input)
			if err != tc.want || id != (UUID{}) {
				t.Fatal("畸形输入应返回错误和零值")
			}
			if format, diag := ValidateString(tc.input); format != FormatInvalid || diag != err {
				t.Fatal("校验和解析应报告相同的错误")
			}
			if tc.input != "" && strings.Contains(err.Error(), tc.input) {
				t.Fatal("错误信息包含原始输入")
			}
		})
	}
}

func TestValidateString(t *testing.T) {
	const canonical = "2418d087-648d-4990-86e8-19dca1d006d3"
	for _, tc := range []struct {
		name, input string
		want        StringFormat
	}{
		{"short name", "a", FormatName},
		{"30 byte name", strings.Repeat("名", 10), FormatName},
		{"compact", strings.ReplaceAll(canonical, "-", ""), FormatCompact},
		{"grouped", "2418d087-648d4990-86e819dca1d006d3", FormatGrouped},
		{"canonical", strings.ToUpper(canonical), FormatCanonical},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if format, err := ValidateString(tc.input); err != nil || format != tc.want {
				t.Fatal("UUID 格式识别错误")
			}
			id, err := ParseString(tc.input)
			if err != nil || (tc.want != FormatName && id.String() != canonical) {
				t.Fatal("解析结果与校验结果不一致")
			}
		})
	}
}

func TestParseBytesLength(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int
	}{
		{"empty", 0}, {"short", 15}, {"long", 17},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			input := []byte(strings.Repeat("x", tc.size))
			id, err := ParseBytes(input)
			if err != ErrInvalidLength || id != (UUID{}) {
				t.Fatal("无效长度应返回零值，错误信息不得包含输入字节")
			}
		})
	}
}

func TestParseString(t *testing.T) {
	str := "2418d087-648d-4990-86e8-19dca1d006d3"
	expectedBytes := []byte{0x24, 0x18, 0xd0, 0x87, 0x64, 0x8d, 0x49, 0x90, 0x86, 0xe8, 0x19, 0xdc, 0xa1, 0xd0, 0x06, 0xd3}

	uuid, err := ParseString(str)
	common.Must(err)
	if r := cmp.Diff(expectedBytes, uuid.Bytes()); r != "" {
		t.Fatal(r)
	}

	u0, _ := ParseString("example")
	u5, _ := ParseString("feb54431-301b-52bb-a6dd-e1e93e81bb9e")
	if r := cmp.Diff(u0, u5); r != "" {
		t.Fatal(r)
	}

	_, err = ParseString("2418d087-648k-4990-86e8-19dca1d006d3")
	if err == nil {
		t.Fatal("Expect error but nil")
	}

	_, err = ParseString("2418d087-648d-4990-86e8-19dca1d0")
	if err == nil {
		t.Fatal("Expect error but nil")
	}
}

func TestNewUUID(t *testing.T) {
	uuid := New()
	uuid2, err := ParseString(uuid.String())

	common.Must(err)
	if uuid.String() != uuid2.String() {
		t.Error("uuid string: ", uuid.String(), " != ", uuid2.String())
	}
	if r := cmp.Diff(uuid.Bytes(), uuid2.Bytes()); r != "" {
		t.Error(r)
	}
}

func TestRandom(t *testing.T) {
	uuid := New()
	uuid2 := New()

	if uuid.String() == uuid2.String() {
		t.Error("duplicated uuid")
	}
}

func TestEquals(t *testing.T) {
	var uuid *UUID
	var uuid2 *UUID
	if !uuid.Equals(uuid2) {
		t.Error("empty uuid should equal")
	}

	uuid3 := New()
	if uuid.Equals(&uuid3) {
		t.Error("nil uuid equals non-nil uuid")
	}
}
