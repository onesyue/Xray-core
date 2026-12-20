package outbound

import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/proxy"
)

type firstPayloadReader struct {
	buf.Reader
	mb  buf.MultiBuffer
	err error
}

func (r firstPayloadReader) ReadMultiBufferTimeout(time.Duration) (buf.MultiBuffer, error) {
	return r.mb, r.err
}

func TestFirstPayloadTerminalRead(t *testing.T) {
	for _, tc := range []struct {
		data    string
		readErr error
		done    bool
		wantErr error
	}{
		{"", io.EOF, true, nil},
		{"final", io.EOF, true, nil},
		{"partial", io.ErrUnexpectedEOF, false, io.ErrUnexpectedEOF},
		{"next", nil, false, nil},
		{"", buf.ErrReadTimeout, false, nil},
	} {
		var out bytes.Buffer
		w := buf.NewBufferedWriter(buf.NewWriter(&out))
		_, _ = w.Write([]byte("header"))
		b := buf.New()
		_, _ = b.Write([]byte(tc.data))
		src := firstPayloadReader{mb: buf.MultiBuffer{b}, err: tc.readErr}
		done, err := writeFirstPayload(context.Background(), src, w, w, false)
		if err != tc.wantErr || done != tc.done || out.String() != "header"+tc.data || b.Cap() != 0 {
			t.Errorf("read %v gave %q, done %t, err %v, capacity %d", tc.readErr, out.String(), done, err, b.Cap())
		}
	}
}

func TestFirstPayloadVisionTimeout(t *testing.T) {
	var out bytes.Buffer
	w := buf.NewBufferedWriter(buf.NewWriter(&out))
	state := proxy.NewTrafficState(make([]byte, 16))
	vision := proxy.NewVisionWriter(w, state, true, context.Background(), nil, nil, []uint32{0, 0, 0, 0})
	done, err := writeFirstPayload(context.Background(), firstPayloadReader{err: buf.ErrReadTimeout}, vision, w, true)
	if done || err != nil || out.Len() != 21 || out.Bytes()[16] != proxy.CommandPaddingContinue {
		t.Fatalf("empty Vision padding: %d bytes, done %t, err %v", out.Len(), done, err)
	}
}

func TestFirstPayloadReadFailureDoesNotFlush(t *testing.T) {
	var out bytes.Buffer
	w := buf.NewBufferedWriter(buf.NewWriter(&out))
	_, _ = w.Write([]byte("header"))
	b := buf.New()
	src := firstPayloadReader{mb: buf.MultiBuffer{b}, err: io.ErrClosedPipe}
	done, err := writeFirstPayload(context.Background(), src, w, w, true)
	if err != io.ErrClosedPipe || done || b.Cap() != 0 || out.Len() != 0 {
		t.Fatalf("closed input sent %d bytes, done %t, err %v, capacity %d", out.Len(), done, err, b.Cap())
	}
}
