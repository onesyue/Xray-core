package encoding

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/signal"
	"github.com/xtls/xray-core/common/uuid"
	"github.com/xtls/xray-core/proxy"
	"github.com/xtls/xray-core/proxy/vless"
)

type shortWriter struct {
	n   int
	err error
}

func (w shortWriter) Write([]byte) (int, error) { return w.n, w.err }

func TestVLESSShortWrites(t *testing.T) {
	req := &protocol.RequestHeader{
		User:    &protocol.MemoryUser{Account: &vless.MemoryAccount{ID: protocol.NewID(uuid.UUID{1})}},
		Command: protocol.RequestCommandMux,
	}
	for _, tc := range []struct {
		writer shortWriter
		want   error
	}{
		{shortWriter{}, io.ErrShortWrite},
		{shortWriter{1, nil}, io.ErrShortWrite},
		{shortWriter{1, io.ErrClosedPipe}, io.ErrClosedPipe},
	} {
		if err := EncodeRequestHeader(tc.writer, req, &Addons{}); !errors.Is(err, tc.want) {
			t.Errorf("request returned %v, want %v", err, tc.want)
		}
		if err := EncodeResponseHeader(tc.writer, req, &Addons{}); !errors.Is(err, tc.want) {
			t.Errorf("response returned %v, want %v", err, tc.want)
		}
		w := NewLengthPacketWriter(tc.writer)
		mb := buf.MergeBytes(nil, []byte("packet"))
		b := mb[0]
		if err := w.WriteMultiBuffer(mb); !errors.Is(err, tc.want) {
			t.Errorf("packet returned %v, want %v", err, tc.want)
		}
		if b.Cap() != 0 || mb[0] != nil || len(w.cache) != 0 {
			t.Fatal("failed write retained packet")
		}
		var out bytes.Buffer
		w.Writer = &out
		if err := w.WriteMultiBuffer(buf.MergeBytes(nil, []byte("x"))); err != nil || out.String() != "\x00\x01x" {
			t.Fatal("stale packet data after failed write")
		}
	}
}

func TestVLESSLengthBoundary(t *testing.T) {
	var out bytes.Buffer
	w := NewLengthPacketWriter(&out)
	mb := buf.MergeBytes(nil, make([]byte, 1<<16))
	first, last := mb[0], mb[len(mb)-1]
	if err := w.WriteMultiBuffer(mb); err == nil || out.Len() != 0 || first.Cap() != 0 || last.Cap() != 0 {
		t.Fatal("overflowing packet was written or retained")
	}
	mb = buf.MergeBytes(nil, make([]byte, 1<<16-1))
	mb = append(mb, nil)
	if err := w.WriteMultiBuffer(mb); err != nil || out.Len() != 1<<16+1 || !bytes.HasPrefix(out.Bytes(), []byte{255, 255}) {
		t.Fatal("maximum length packet failed")
	}
}

type finalRead struct {
	mb  buf.MultiBuffer
	err error
}

func (r finalRead) ReadMultiBuffer() (buf.MultiBuffer, error) { return r.mb, r.err }

type finalWrite struct {
	data string
	err  error
}

func (w *finalWrite) WriteMultiBuffer(mb buf.MultiBuffer) error {
	defer buf.ReleaseMulti(mb)
	w.data += mb.String()
	return w.err
}

func TestXtlsReadTerminalBuffers(t *testing.T) {
	for _, tc := range []struct {
		data                    string
		readErr, writeErr, want error
	}{
		{"", io.EOF, nil, nil},
		{"last", io.EOF, nil, nil},
		{"part", io.ErrUnexpectedEOF, nil, io.ErrUnexpectedEOF},
		{"lost", io.EOF, io.EOF, io.EOF},
		{"lost", io.ErrUnexpectedEOF, io.ErrClosedPipe, io.ErrClosedPipe},
	} {
		b := buf.New()
		_, _ = b.Write([]byte(tc.data))
		r := finalRead{buf.MultiBuffer{b}, tc.readErr}
		w := &finalWrite{err: tc.writeErr}
		err := XtlsRead(r, w, new(signal.ActivityTimer), nil, proxy.NewTrafficState(nil), true, context.Background())
		if err != tc.want || w.data != tc.data || b.Cap() != 0 || r.mb[0] != nil {
			t.Errorf("read %v, write %v: got %q, err %v, remaining capacity %d", tc.readErr, tc.writeErr, w.data, err, b.Cap())
		}
	}
}
