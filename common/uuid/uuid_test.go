package uuid_test

import (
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

func TestParseStringMalformed(t *testing.T) {
	const compact = "2418d087648d499086e819dca1d006d3"
	for _, tc := range []struct {
		name, input string
	}{
		{"empty", ""},
		{"between name and UUID", compact[:31]},
		{"too long", compact + "00000"},
		{"leading separator", "-" + compact},
		{"misplaced separator", "2418-d087" + compact[8:]},
		{"repeated separator", "2418d087--" + compact[8:]},
		{"truncated final group", "2418d087-" + compact[8:31]},
		{"invalid final digit", compact[:31] + "z"},
		{"trailing separator", compact + "-"},
		{"extra digit", compact + "0"},
		{"trailing text", compact + "junk"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseString(tc.input)
			if err == nil || got != (UUID{}) {
				t.Fatalf("ParseString(%q) = %x, %v, want zero UUID and an error", tc.input, got, err)
			}
		})
	}
}

func TestParseStringRoundTrip(t *testing.T) {
	const canonical = "2418d087-648d-4990-86e8-19dca1d006d3"
	for _, tc := range []struct {
		name, input, want string
	}{
		{"zero", "00000000000000000000000000000000", "00000000-0000-0000-0000-000000000000"},
		{"compact uppercase", "2418D087648D499086E819DCA1D006D3", canonical},
		{"optional separators", "2418d087-648d4990-86e819dca1d006d3", canonical},
		{"shortest name", "x", ""},
		{"longest name", "012345678901234567890123456789", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id, err := ParseString(tc.input)
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == "" {
				if id[6]>>4 != 5 || id[8]>>6 != 2 {
					t.Fatalf("expected a version 5 UUID for %q, got %s", tc.input, id.String())
				}
			} else if id.String() != tc.want {
				t.Fatalf("String() = %q, want %q", id.String(), tc.want)
			}
			if got, err := ParseString(id.String()); err != nil || got != id {
				t.Fatalf("string round trip = %x, %v, want %x", got, err, id)
			}
			if got, err := ParseBytes(id.Bytes()); err != nil || got != id {
				t.Fatalf("byte round trip = %x, %v, want %x", got, err, id)
			}
		})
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
