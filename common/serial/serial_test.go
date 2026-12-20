package serial_test

import (
	"bytes"
	"io"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/serial"
)

type limitedWriter struct {
	n   int
	err error
}

func (w limitedWriter) Write([]byte) (int, error) { return w.n, w.err }

func TestShortWrites(t *testing.T) {
	for _, tc := range []struct {
		name  string
		write func(io.Writer) (int, error)
	}{
		{"uint16", func(w io.Writer) (int, error) { return serial.WriteUint16(w, 1) }},
		{"uint64", func(w io.Writer) (int, error) { return serial.WriteUint64(w, 1) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if n, err := tc.write(nil); n != 0 || err == nil {
				t.Error("空写入器应返回错误")
			}
			if n, err := tc.write((*bytes.Buffer)(nil)); n != 0 || err == nil {
				t.Error("有类型的空写入器应返回错误")
			}
			if n, err := tc.write(limitedWriter{n: 1}); n != 1 || err != io.ErrShortWrite {
				t.Errorf("短写结果为 (%d, %v)", n, err)
			}
			for _, invalid := range []int{-1, 9} {
				if n, err := tc.write(limitedWriter{n: invalid}); n != 0 || err == nil {
					t.Errorf("未拒绝非法的写入字节数 %d", invalid)
				}
			}
			if n, err := tc.write(limitedWriter{1, io.ErrClosedPipe}); n != 1 || err != io.ErrClosedPipe {
				t.Errorf("底层错误丢失，结果为 (%d, %v)", n, err)
			}
		})
	}
}

func TestUint16Serial(t *testing.T) {
	b := buf.New()
	defer b.Release()

	n, err := serial.WriteUint16(b, 10)
	common.Must(err)
	if n != 2 {
		t.Error("expect 2 bytes writtng, but actually ", n)
	}
	if diff := cmp.Diff(b.Bytes(), []byte{0, 10}); diff != "" {
		t.Error(diff)
	}
}

func TestUint64Serial(t *testing.T) {
	b := buf.New()
	defer b.Release()

	n, err := serial.WriteUint64(b, 10)
	common.Must(err)
	if n != 8 {
		t.Error("expect 8 bytes writtng, but actually ", n)
	}
	if diff := cmp.Diff(b.Bytes(), []byte{0, 0, 0, 0, 0, 0, 0, 10}); diff != "" {
		t.Error(diff)
	}
}

func TestReadUint16(t *testing.T) {
	if _, err := serial.ReadUint16(nil); err == nil {
		t.Error("空读取器应返回错误")
	}
	if _, err := serial.ReadUint16((*bytes.Reader)(nil)); err == nil {
		t.Error("有类型的空读取器应返回错误")
	}
	if v, err := serial.ReadUint16(bytes.NewReader(nil)); v != 0 || err != io.EOF {
		t.Errorf("空输入结果为 (%d, %v)", v, err)
	}
	if v, err := serial.ReadUint16(bytes.NewReader([]byte{1})); v != 0 || err != io.ErrUnexpectedEOF {
		t.Errorf("截断输入结果为 (%d, %v)", v, err)
	}
	testCases := []struct {
		Input  []byte
		Output uint16
	}{
		{
			Input:  []byte{0, 1},
			Output: 1,
		},
	}

	for _, testCase := range testCases {
		v, err := serial.ReadUint16(bytes.NewReader(testCase.Input))
		common.Must(err)
		if v != testCase.Output {
			t.Error("for input ", testCase.Input, " expect output ", testCase.Output, " but got ", v)
		}
	}
}

func BenchmarkReadUint16(b *testing.B) {
	reader := buf.New()
	defer reader.Release()

	common.Must2(reader.Write([]byte{0, 1}))
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		_, err := serial.ReadUint16(reader)
		common.Must(err)
		reader.Clear()
		reader.Extend(2)
	}
}

func BenchmarkWriteUint64(b *testing.B) {
	writer := buf.New()
	defer writer.Release()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		_, err := serial.WriteUint64(writer, 8)
		common.Must(err)
		writer.Clear()
	}
}
