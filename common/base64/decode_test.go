package base64

import (
	"bytes"
	"testing"
)

func TestDecodeFormats(t *testing.T) {
	compressed, err := Encode([]byte("x"), true)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, value, want string
	}{
		{"unprefixed", "eA==", "x"},
		{"single padding", "eHk=", "xy"},
		{"base64", Prefix + "eA==", "x"},
		{"gzip", compressed, "x"},
		{"empty", Prefix, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := Decode(tc.value)
			if err != nil || !bytes.Equal(data, []byte(tc.want)) {
				t.Fatalf("Decode = %q, %v; want %q", data, err, tc.want)
			}
		})
	}
}

func TestDecodeMalformedPadding(t *testing.T) {
	compressed, err := Encode([]byte("x"), true)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, value string
	}{
		{"leading", "=eA="},
		{"missing", "eA"},
		{"incomplete", "eA="},
		{"excess", "eA==="},
		{"interior", "eA=A"},
		{"after complete group", Prefix + "YWJjeA="},
		{"data after padding", Prefix + "eA==eA=="},
		{"extra padding after gzip", compressed + "="},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := Decode(tc.value)
			if err == nil || data != nil {
				t.Fatalf("Decode(%q) = %q, %v, want nil data and an error", tc.value, data, err)
			}
		})
	}
}
