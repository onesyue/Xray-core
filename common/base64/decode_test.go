package base64

import (
	"bytes"
	"encoding/base64"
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
		{"wrapped", "YWJj\r\neA==", "abcx"},
		{"single padding", "eHk=", "xy"},
		{"base64", Prefix + "eA==", "x"},
		{"gzip", compressed, "x"},
		{"empty", Prefix, ""},
		{"unprefixed empty", "", ""},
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
		{"nonzero four pad bits", "eB=="},
		{"nonzero two pad bits", Prefix + "eHl="},
		{"bad pad bits after complete group", "YWJjeB=="},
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

func TestDecodeInvalidGzip(t *testing.T) {
	encoded, err := Encode([]byte("payload"), true)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := base64.StdEncoding.DecodeString(encoded[len(GzipPrefix):])
	if err != nil {
		t.Fatal(err)
	}
	truncated := raw[:len(raw)-8]
	raw[len(raw)-8] ^= 1 // Corrupt the CRC in the gzip trailer.
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"missing stream", nil},
		{"invalid header", []byte("plain text")},
		{"missing trailer", truncated},
		{"bad checksum", raw},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := Decode(GzipPrefix + base64.StdEncoding.EncodeToString(tc.data))
			if err == nil || data != nil {
				t.Fatalf("Decode = %q, %v, want nil data and an error", data, err)
			}
		})
	}
}
