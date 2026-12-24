package serial

import (
	"encoding/binary"
	"errors"
	"io"
	"reflect"
)

func isNilPointer(value any) bool {
	v := reflect.ValueOf(value)
	return value == nil || v.Kind() == reflect.Pointer && v.IsNil()
}

// ReadUint16 reads first two bytes from the reader, and then converts them to an uint16 value.
func ReadUint16(reader io.Reader) (uint16, error) {
	if isNilPointer(reader) {
		return 0, errors.New("读取器为空")
	}
	var b [2]byte
	if _, err := io.ReadFull(reader, b[:]); err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint16(b[:]), nil
}

// WriteUint16 writes an uint16 value into writer.
func WriteUint16(writer io.Writer, value uint16) (int, error) {
	var b [2]byte
	binary.BigEndian.PutUint16(b[:], value)
	return writeUint(writer, b[:])
}

// WriteUint64 writes an uint64 value into writer.
func WriteUint64(writer io.Writer, value uint64) (int, error) {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], value)
	return writeUint(writer, b[:])
}

func writeUint(writer io.Writer, b []byte) (int, error) {
	if isNilPointer(writer) {
		return 0, errors.New("写入器为空")
	}
	n, err := writer.Write(b)
	if n < 0 || n > len(b) {
		if err == nil {
			err = errors.New("写入器返回的字节数无效")
		}
		return 0, err
	}
	if err == nil && n < len(b) {
		err = io.ErrShortWrite
	}
	return n, err
}
