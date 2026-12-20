package buf_test

import (
	"bytes"
	"io"
	"testing"

	"github.com/xtls/xray-core/common/buf"
)

type multiBufferSnapshot struct {
	Nil          bool
	Slots        int
	NilSlots     int
	EmptyBuffers int
	Bytes        int64
}

// Count readable bytes without retaining payloads or pooled buffers.
func snapshotMultiBuffer(mb buf.MultiBuffer) multiBufferSnapshot {
	s := multiBufferSnapshot{Nil: mb == nil, Slots: len(mb)}
	for _, b := range mb {
		switch {
		case b == nil:
			s.NilSlots++
		case b.IsEmpty():
			s.EmptyBuffers++
		default:
			s.Bytes += int64(b.Len())
		}
	}
	return s
}

func TestMultiBufferEmptySnapshot(t *testing.T) {
	empty := buf.New()
	defer empty.Release()
	for _, tc := range []struct {
		name string
		mb   buf.MultiBuffer
		want multiBufferSnapshot
	}{
		{"nil", nil, multiBufferSnapshot{Nil: true}},
		{"empty", buf.MultiBuffer{}, multiBufferSnapshot{}},
		{"nil slot", buf.MultiBuffer{nil}, multiBufferSnapshot{Slots: 1, NilSlots: 1}},
		{"mixed empty", buf.MultiBuffer{nil, empty}, multiBufferSnapshot{Slots: 2, NilSlots: 1, EmptyBuffers: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := snapshotMultiBuffer(tc.mb); got != tc.want {
				t.Fatalf("snapshot = %+v, want %+v", got, tc.want)
			}
			if !tc.mb.IsEmpty() || tc.mb.Len() != 0 {
				t.Fatal("empty MultiBuffer reports content")
			}
			c := buf.MultiBufferContainer{MultiBuffer: tc.mb}
			if n, err := c.Read(make([]byte, 1)); n != 0 || err != io.EOF {
				t.Fatalf("Read = (%d, %v), want (0, EOF)", n, err)
			}
			if tc.want.EmptyBuffers != 0 && empty.Cap() == 0 {
				t.Fatal("empty buffer released before Close")
			}
			if err := c.Close(); err != nil || len(c.MultiBuffer) != 0 {
				t.Fatalf("Close = %v, remaining slots = %d", err, len(c.MultiBuffer))
			}
			if tc.want.EmptyBuffers != 0 && empty.Cap() != 0 {
				t.Error("Close did not release the empty buffer")
			}
			if got := snapshotMultiBuffer(tc.mb); got.NilSlots != len(tc.mb) {
				t.Fatalf("Close retained buffers in original slice: %+v", got)
			}
		})
	}
}

func TestSplitBytesReleaseBoundary(t *testing.T) {
	payload := append(bytes.Repeat([]byte{'a'}, buf.Size), 'b', 'c')
	for _, tc := range []struct {
		name     string
		take     int
		released int
	}{
		{"zero", 0, 0},
		{"before boundary", buf.Size - 1, 0},
		{"exact boundary", buf.Size, 1},
		{"past boundary", buf.Size + 1, 1},
		{"all", len(payload), 2},
		{"oversized", len(payload) + 1, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mb := buf.MergeBytes(nil, payload)
			defer buf.ReleaseMulti(mb)
			initial := multiBufferSnapshot{Slots: 2, Bytes: int64(len(payload))}
			if got := snapshotMultiBuffer(mb); got != initial {
				t.Fatalf("initial snapshot = %+v, want %+v", got, initial)
			}
			original := [2]*buf.Buffer{mb[0], mb[1]}
			dst := make([]byte, tc.take)
			rest, n := buf.SplitBytes(mb, dst)
			want := min(tc.take, len(payload))
			if n != want || !bytes.Equal(dst[:n], payload[:want]) {
				t.Fatalf("SplitBytes copied %d bytes, want the first %d", n, want)
			}
			left := multiBufferSnapshot{Slots: 2 - tc.released, Bytes: int64(len(payload) - want)}
			if got := snapshotMultiBuffer(rest); got != left {
				t.Fatalf("remaining snapshot = %+v, want %+v", got, left)
			}
			for i, b := range original {
				if i < tc.released {
					if mb[i] != nil || b.Cap() != 0 {
						t.Errorf("consumed buffer %d was not released and detached", i)
					}
				} else if rest[i-tc.released] != b || b.Cap() == 0 {
					t.Errorf("unconsumed buffer %d lost ownership", i)
				}
			}
			tail := make([]byte, len(payload)-want)
			if rest.Copy(tail) != len(tail) || !bytes.Equal(tail, payload[want:]) {
				t.Error("remaining bytes differ from the original suffix")
			}
		})
	}
}
