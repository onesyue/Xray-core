package base64

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"errors"
	"io"
	"strings"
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
		{"base64", Prefix + "eA==", "x"},
		{"line break", Prefix + "eA\r\n==", "x"},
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

func TestDecodeRejectsPartialData(t *testing.T) {
	encoded, err := Encode([]byte("sample"), true)
	if err != nil {
		t.Fatal(err)
	}
	compressed, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(encoded, GzipPrefix))
	if err != nil {
		t.Fatal(err)
	}
	wrap := func(data []byte) string {
		return GzipPrefix + base64.StdEncoding.EncodeToString(data)
	}
	corrupt := bytes.Clone(compressed)
	corrupt[len(corrupt)-8] ^= 1
	for _, tc := range []struct {
		name, input string
		cause       error
	}{
		{"truncated block", "YWJjZ", base64.CorruptInputError(4)},
		{"missing padding", Prefix + "eA", base64.CorruptInputError(0)},
		{"invalid character", GzipPrefix + "YWJj!", base64.CorruptInputError(4)},
		{"empty gzip", GzipPrefix, io.EOF},
		{"truncated header", wrap(compressed[:5]), io.ErrUnexpectedEOF},
		{"truncated trailer", wrap(compressed[:len(compressed)-1]), io.ErrUnexpectedEOF},
		{"invalid checksum", wrap(corrupt), gzip.ErrChecksum},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			data, err := Decode(tc.input)
			if data != nil || !errors.Is(err, tc.cause) {
				t.Fatal("解码失败时应丢弃部分结果并保留错误原因")
			}
			if strings.Contains(err.Error(), tc.input) || strings.Contains(err.Error(), "sample") {
				t.Fatal("解码错误信息包含输入数据")
			}
		})
	}
}
