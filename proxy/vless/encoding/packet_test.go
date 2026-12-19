package encoding

import (
	"bytes"
	"io"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
)

func TestLengthPacketWriterReleasesEmptyBuffers(t *testing.T) {
	var out bytes.Buffer
	w := NewLengthPacketWriter(&out)
	a, b := buf.New(), buf.New()
	mb := buf.MultiBuffer{a, b}
	if w.WriteMultiBuffer(mb) != nil || out.Len() != 0 {
		t.Fatal("empty packet was written")
	}
	if mb[0] != nil || mb[1] != nil || a.Cap() != 0 || b.Cap() != 0 {
		t.Fatal("empty buffers were not released")
	}
}

func TestLengthPacketRoundTrip(t *testing.T) {
	payload := bytes.Repeat([]byte{3}, buf.Size+2)
	mb := buf.MergeBytes(nil, payload)
	var out bytes.Buffer
	if NewLengthPacketWriter(&out).WriteMultiBuffer(mb) != nil || !mb.IsEmpty() {
		t.Fatal("writer did not consume packet")
	}
	got, err := NewLengthPacketReader(&out).ReadMultiBuffer()
	defer buf.ReleaseMulti(got)
	if err != nil || !bytes.Equal([]byte(got.String()), payload) || out.Len() != 0 {
		t.Fatal("multi-buffer packet did not round-trip")
	}
}

func TestLengthPacketReaderReleasesTruncatedPayload(t *testing.T) {
	for _, n := range []int{0, 1, buf.Size, buf.Size + 1} {
		var allocated []*buf.Buffer
		newBuffer := func() *buf.Buffer {
			b := buf.New()
			allocated = append(allocated, b)
			return b
		}
		got, err := readPacketPayload(bytes.NewReader(make([]byte, n)), buf.Size+2, newBuffer)
		if got != nil || err == nil || len(allocated) != 1+n/buf.Size {
			t.Fatal("truncated payload was not rejected at the expected block")
		}
		want := io.ErrUnexpectedEOF
		if n%buf.Size == 0 {
			want = io.EOF
		}
		if errors.Cause(err) != want {
			t.Fatal("read failure was masked")
		}
		for _, b := range allocated {
			if b.Cap() != 0 {
				t.Fatal("pooled buffer retained after a payload read error")
			}
		}
	}
}
