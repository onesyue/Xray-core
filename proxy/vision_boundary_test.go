package proxy

import (
	"bytes"
	"context"
	"io"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/buf"
)

type visionRead struct {
	mb  buf.MultiBuffer
	err error
}

func (r *visionRead) ReadMultiBuffer() (buf.MultiBuffer, error) {
	mb := r.mb
	r.mb = nil
	return mb, r.err
}

func TestVisionLargeBufferRoundTrip(t *testing.T) {
	id := bytes.Repeat([]byte{7}, 16)
	payload := bytes.Repeat([]byte("large"), 5*buf.Size)
	input := buf.NewWithSize(int32(len(payload)))
	_, _ = input.Write(payload)
	wire := new(buf.MultiBufferContainer)
	defer func() { _ = wire.Close() }()
	w := NewVisionWriter(wire, NewTrafficState(id), true, context.Background(), nil, nil, []uint32{0, 0, 0, 0})
	if err := w.WriteMultiBuffer(buf.MultiBuffer{input}); err != nil {
		t.Fatal(err)
	}
	if input.Cap() != 0 {
		t.Fatal("writer retained the original buffer")
	}
	for _, b := range wire.MultiBuffer {
		if b.Len() > buf.Size {
			t.Fatalf("oversized frame %d", b.Len())
		}
	}
	// A transport can coalesce several frames into one large read.
	raw := buf.NewWithSize(wire.Len())
	raw.Extend(wire.Len())
	wire.Copy(raw.Bytes())
	r := NewVisionReader(&visionRead{buf.MultiBuffer{raw}, io.EOF}, NewTrafficState(id), true, context.Background(), nil, nil, nil, nil)
	got, err := r.ReadMultiBuffer()
	defer buf.ReleaseMulti(got)
	if err != io.EOF || raw.Cap() != 0 || !bytes.Equal([]byte(got.String()), payload) {
		t.Fatalf("got %d of %d bytes, err %v, input capacity %d", got.Len(), len(payload), err, raw.Cap())
	}
}

func TestVisionSplitFrame(t *testing.T) {
	id := bytes.Repeat([]byte{3}, 16)
	frame := append(bytes.Clone(id), CommandPaddingEnd, 0, 2, 0, 1, 'a', 'b', 0)
	for cut := 1; cut < len(frame); cut++ {
		first := buf.MergeBytes(nil, frame[:cut])
		b := first[0]
		src := &visionRead{first, nil}
		r := NewVisionReader(src, NewTrafficState(id), false, context.Background(), nil, nil, nil, nil)
		got, err := r.ReadMultiBuffer()
		before := got.String()
		buf.ReleaseMulti(got)
		if err != nil || b.Cap() != 0 || !r.trafficState.Outbound.WithinPaddingBuffers {
			t.Fatalf("cut %d ended padding early or retained input, err %v", cut, err)
		}
		src.mb, src.err = buf.MergeBytes(nil, frame[cut:]), io.EOF
		got, err = r.ReadMultiBuffer()
		data := before + got.String()
		buf.ReleaseMulti(got)
		if err != io.EOF || data != "ab" || r.trafficState.Outbound.WithinPaddingBuffers {
			t.Fatalf("cut %d returned %q, err %v", cut, data, err)
		}
	}
}

func TestVisionTruncatedFrame(t *testing.T) {
	id := bytes.Repeat([]byte{4}, 16)
	frame := append(bytes.Clone(id), CommandPaddingContinue, 0, 0, 0, 0, CommandPaddingDirect, 0, 2, 0, 1, 'a', 'b', 0)
	for cut := 21; cut < len(frame); cut++ {
		for _, sameRead := range []bool{true, false} {
			src := &visionRead{mb: buf.MergeBytes(nil, frame[:cut])}
			if sameRead {
				src.err = io.EOF
			}
			state := NewTrafficState(id)
			r := NewVisionReader(src, state, true, context.Background(), nil, nil, nil, nil)
			got, err := r.ReadMultiBuffer()
			data := got.String()
			buf.ReleaseMulti(got)
			if !sameRead && err == nil {
				src.mb, src.err = buf.MultiBuffer{buf.New()}, io.EOF
				got, err = r.ReadMultiBuffer()
				buf.ReleaseMulti(got)
			}
			want := io.ErrUnexpectedEOF
			if cut == 21 {
				want = io.EOF
			}
			if err != want || data != string(frame[26:max(26, cut)]) || state.Inbound.UplinkReaderDirectCopy {
				t.Fatalf("cut %d, same read %t: data %q err %v, want %v without direct copy", cut, sameRead, data, err, want)
			}
		}
	}
}

func TestVisionSharedFilter(t *testing.T) {
	state := NewTrafficState(make([]byte, 16))
	r := NewVisionReader(&visionRead{buf.MergeBytes(nil, []byte("response")), io.EOF}, state, false, context.Background(), nil, nil, nil, nil)
	w := NewVisionWriter(buf.Discard, state, true, context.Background(), nil, nil, nil)
	var wg sync.WaitGroup
	wg.Go(func() {
		mb, err := r.ReadMultiBuffer()
		defer buf.ReleaseMulti(mb)
		if err != io.EOF || mb.String() != "response" {
			t.Error("lost response")
		}
	})
	wg.Go(func() {
		if err := w.WriteMultiBuffer(buf.MergeBytes(nil, []byte("request"))); err != nil {
			t.Error(err)
		}
	})
	wg.Wait()
	if state.NumberOfPacketToFilter != 6 {
		t.Fatal("lost filter update")
	}
}

func TestVisionUnframedPrefix(t *testing.T) {
	id := bytes.Repeat([]byte{5}, 16)
	for _, tail := range []string{"", "plain"} {
		src := &visionRead{mb: buf.MergeBytes(nil, id[:3])}
		r := NewVisionReader(src, NewTrafficState(id), true, context.Background(), nil, nil, nil, nil)
		got, err := r.ReadMultiBuffer()
		if err != nil || !got.IsEmpty() {
			t.Fatal("possible UUID was forwarded prematurely")
		}
		buf.ReleaseMulti(got)
		src.mb, src.err = buf.MergeBytes(nil, []byte(tail)), io.EOF
		got, err = r.ReadMultiBuffer()
		if err != io.EOF || got.String() != string(id[:3])+tail {
			t.Errorf("unframed data %q, err %v", got.String(), err)
		}
		buf.ReleaseMulti(got)
	}
}

func TestVisionServerHelloSessionIDBounds(t *testing.T) {
	hello := make([]byte, 79)
	copy(hello, TlsServerHandShakeStart)
	hello[4], hello[5], hello[43] = 74, TlsHandshakeTypeServerHello, 255
	copy(hello[60:], Tls13SupportedVersions)
	state := NewTrafficState(nil)
	state.Cipher = 0x1301
	XtlsFilterTls(buf.MultiBuffer{buf.FromBytes(hello)}, state, context.Background())
	if state.EnableXtls || state.Cipher != 0 {
		t.Fatal("invalid session ID length reused a cipher")
	}
}
