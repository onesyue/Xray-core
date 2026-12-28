package proxy

import (
	"bytes"
	"context"
	stderrors "errors"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/signal"
)

func legacyIsCompleteRecordReference(raw []byte) bool {
	headerLen := 5
	recordLen := 0
	i := 0
	for i < len(raw) {
		if headerLen > 0 {
			data := raw[i]
			i++
			switch headerLen {
			case 5:
				if data != 0x17 {
					return false
				}
			case 4, 3:
				if data != 0x03 {
					return false
				}
			case 2:
				recordLen = int(data) << 8
			case 1:
				recordLen |= int(data)
			}
			headerLen--
		} else if recordLen > 0 {
			if len(raw)-i < recordLen {
				return false
			}
			i += recordLen
			recordLen = 0
			headerLen = 5
		} else {
			return false
		}
	}
	return headerLen == 5 && recordLen == 0
}

func splitIntoMultiBuffer(t *testing.T, raw []byte, splits []int) buf.MultiBuffer {
	t.Helper()
	var mb buf.MultiBuffer
	pos := 0
	for _, sz := range splits {
		if pos >= len(raw) {
			break
		}
		end := pos + sz
		if end > len(raw) {
			end = len(raw)
		}
		b := buf.New()
		if _, err := b.Write(raw[pos:end]); err != nil {
			t.Fatal(err)
		}
		mb = append(mb, b)
		pos = end
	}
	if pos < len(raw) {
		b := buf.New()
		if _, err := b.Write(raw[pos:]); err != nil {
			t.Fatal(err)
		}
		mb = append(mb, b)
	}
	return mb
}

func makeTLSAppRecord(bodyLen int) []byte {
	out := make([]byte, 5+bodyLen)
	out[0] = 0x17
	out[1] = 0x03
	out[2] = 0x03
	out[3] = byte(bodyLen >> 8)
	out[4] = byte(bodyLen)
	for i := range bodyLen {
		out[5+i] = byte(i)
	}
	return out
}

func TestIsCompleteRecordEquivalenceAcrossSplits(t *testing.T) {
	if !IsCompleteRecord(nil) {
		t.Fatal("empty MultiBuffer must return true")
	}

	twoRecords := append(makeTLSAppRecord(7), makeTLSAppRecord(23)...)
	cases := []struct {
		name string
		raw  []byte
	}{
		{name: "singlecomplete", raw: makeTLSAppRecord(16)},
		{name: "twocomplete", raw: twoRecords},
		{name: "zerolength_end", raw: []byte{0x17, 0x03, 0x03, 0x00, 0x00}},
		{name: "zerolength_followed", raw: append([]byte{0x17, 0x03, 0x03, 0x00, 0x00}, makeTLSAppRecord(4)...)},
		{name: "wrong_type", raw: []byte{0x16, 0x03, 0x03, 0x00, 0x01, 0xff}},
		{name: "wrong_ver_major", raw: []byte{0x17, 0x02, 0x03, 0x00, 0x01, 0xff}},
		{name: "wrong_ver_minor", raw: []byte{0x17, 0x03, 0x01, 0x00, 0x01, 0xff}},
		{name: "truncated_header", raw: []byte{0x17, 0x03, 0x03, 0x00}},
		{name: "truncated_body", raw: makeTLSAppRecord(20)[:15]},
		{name: "second_truncated_header", raw: append(makeTLSAppRecord(5), 0x17, 0x03)},
		{name: "second_truncated_body", raw: append(makeTLSAppRecord(5), makeTLSAppRecord(10)[:8]...)},
	}

	splitPatterns := [][]int{
		{1024},
		{1, 1, 1, 1, 1, 2, 3, 5},
		{2, 2, 2, 2, 2},
		{3, 4, 3, 4},
		{6, 1, 4, 2},
	}

	for _, tc := range cases {
		want := legacyIsCompleteRecordReference(tc.raw)
		for _, sp := range splitPatterns {
			mb := splitIntoMultiBuffer(t, tc.raw, sp)
			got := IsCompleteRecord(mb)
			buf.ReleaseMulti(mb)
			if got != want {
				t.Fatalf("%s splits=%v: IsCompleteRecord = %v, want %v", tc.name, sp, got, want)
			}
		}
	}
}

func TestXtlsPaddingLargeAndSmallBounds(t *testing.T) {
	for _, seed := range [][]uint32{
		{900, 1, 0, 1},
		{900, 500, 900, 256},
		{900, 70000, 100, 70000},
	} {
		in := buf.New()
		_, _ = in.Write([]byte("hello vision"))
		out := XtlsPadding(in, CommandPaddingContinue, nil, true, context.Background(), seed)
		if out.Len() < int32(len("hello vision")+5) {
			out.Release()
			t.Fatalf("seed %v produced short output %d", seed, out.Len())
		}
		out.Release()
	}
}

type tricklingDeadlineReader struct {
	mu       sync.Mutex
	ch       chan []byte
	pending  []byte
	deadline time.Time
	closed   chan struct{}
}

func newTricklingDeadlineReader() *tricklingDeadlineReader {
	return &tricklingDeadlineReader{
		ch:     make(chan []byte, 16),
		closed: make(chan struct{}),
	}
}

func (r *tricklingDeadlineReader) SetReadDeadline(t time.Time) error {
	r.mu.Lock()
	r.deadline = t
	r.mu.Unlock()
	return nil
}

func (r *tricklingDeadlineReader) currentWait() (<-chan time.Time, bool) {
	r.mu.Lock()
	d := r.deadline
	r.mu.Unlock()
	if d.IsZero() {
		return nil, false
	}
	rem := time.Until(d)
	if rem <= 0 {
		ch := make(chan time.Time, 1)
		ch <- time.Now()
		return ch, true
	}
	return time.After(rem), false
}

func (r *tricklingDeadlineReader) Read(p []byte) (int, error) {
	if len(r.pending) > 0 {
		n := copy(p, r.pending)
		r.pending = r.pending[n:]
		return n, nil
	}
	timerCh, expired := r.currentWait()
	if expired {
		return 0, os.ErrDeadlineExceeded
	}
	select {
	case <-r.closed:
		return 0, io.EOF
	case chunk := <-r.ch:
		n := copy(p, chunk)
		if n < len(chunk) {
			r.pending = chunk[n:]
		}
		return n, nil
	case <-timerCh:
		return 0, os.ErrDeadlineExceeded
	}
}

func TestCopyRawConnCountedTrickleRefreshesIdleAndZombieExpires(t *testing.T) {
	origSlice := rawCopyReadSlice
	rawCopyReadSlice = 25 * time.Millisecond
	t.Cleanup(func() { rawCopyReadSlice = origSlice })

	src := newTricklingDeadlineReader()
	var dst bytes.Buffer

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const idleTimeout = 110 * time.Millisecond
	timer := signal.CancelAfterInactivity(ctx, cancel, idleTimeout)
	defer timer.SetTimeout(0)

	done := make(chan error, 1)
	go func() {
		done <- copyRawConnCounted(ctx, &dst, src, nil, func(w int64) {
			if w > 0 {
				timer.Update()
			}
		})
	}()

	// Trickle 6 small 16-byte chunks over 240ms (> 2x idleTimeout, total 96B << 1 MiB):
	// periodic read slicing flushes written > 0 and refreshes timer.Update(), so the
	// active connection stays alive past idleTimeout.
	for range 6 {
		src.ch <- bytes.Repeat([]byte{0x41}, 16)
		time.Sleep(40 * time.Millisecond)
		if ctx.Err() != nil {
			t.Fatalf("active trickling connection timed out prematurely: %v", ctx.Err())
		}
	}

	// Now stop sending altogether (half-open zombie connection): timer must fire
	// within a bounded window instead of hanging 24 hours.
	select {
	case err := <-done:
		if !stderrors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled on idle timeout, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("zombie idle connection did not expire after ConnectionIdle")
	}
	if dst.Len() != 6*16 {
		t.Fatalf("copied %d bytes before idle timeout, want %d", dst.Len(), 6*16)
	}
}

func BenchmarkIsCompleteRecord(b *testing.B) {
	raw := append(makeTLSAppRecord(1400), makeTLSAppRecord(1400)...)
	seg1 := buf.New()
	_, _ = seg1.Write(raw[:1000])
	seg2 := buf.New()
	_, _ = seg2.Write(raw[1000:])
	mb := buf.MultiBuffer{seg1, seg2}
	defer buf.ReleaseMulti(mb)

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if !IsCompleteRecord(mb) {
			b.Fatal("expected complete record")
		}
	}
}

type benchWarnLogHandler struct{}

func (benchWarnLogHandler) Handle(log.Message)     {}
func (benchWarnLogHandler) Severity() log.Severity { return log.Severity_Warning }

type benchDebugLogHandler struct{}

func (benchDebugLogHandler) Handle(log.Message)     {}
func (benchDebugLogHandler) Severity() log.Severity { return log.Severity_Debug }

func TestReshapeMultiBufferZeroDebugAllocations(t *testing.T) {
	log.RegisterHandler(benchWarnLogHandler{})
	ctx := context.Background()

	// 1. Fast-path (no buffer >= buf.Size-21) must allocate 0 objects.
	small := buf.New()
	_, _ = small.Write(bytes.Repeat([]byte{0x42}, 512))
	mbFast := buf.MultiBuffer{small}
	fastAllocs := testing.AllocsPerRun(100, func() {
		mbFast = ReshapeMultiBuffer(ctx, mbFast)
	})
	buf.ReleaseMulti(mbFast)
	if fastAllocs != 0 {
		t.Fatalf("ReshapeMultiBuffer fast-path allocs = %v, want 0", fastAllocs)
	}

	// 2. Reshape path at Warning severity must only allocate the output MultiBuffer
	// slice header (1 alloc when buf.Pool is warm) — zero strconv/string/LogDebug allocs!
	raw := make([]byte, buf.Size)
	for i := range raw {
		raw[i] = byte(i)
	}
	copy(raw[4096:], TlsApplicationDataStart)
	// Warm buf.Pool so buf.New() inside ReshapeMultiBuffer hits the pool without heap alloc.
	warm1, warm2 := buf.New(), buf.New()
	warm1.Release()
	warm2.Release()

	reshapeAllocs := testing.AllocsPerRun(100, func() {
		b1 := buf.New()
		_, _ = b1.Write(raw)
		b2 := buf.New()
		_, _ = b2.Write(raw[:128])
		in := buf.MultiBuffer{b1, b2}
		out := ReshapeMultiBuffer(ctx, in)
		if len(out) != 3 {
			buf.ReleaseMulti(out)
			t.Fatalf("len(out) = %d, want 3", len(out))
		}
		buf.ReleaseMulti(out)
	})
	// b1, b2, and next := buf.New() inside ReshapeMultiBuffer each allocate 1 *buf.Buffer
	// header (their 8 KiB backing arrays hit bytespool with 0 allocs) + 1 mb2 slice = 4 allocs,
	// vs >= 9 allocs when Debug string construction + LogDebug boxing are active.
	if reshapeAllocs != 4 {
		t.Fatalf("ReshapeMultiBuffer warning-level allocs = %v, want 4 (zero debug string/log allocs)", reshapeAllocs)
	}
	log.RegisterHandler(benchDebugLogHandler{})
	debugAllocs := testing.AllocsPerRun(50, func() {
		b1 := buf.New()
		_, _ = b1.Write(raw)
		b2 := buf.New()
		_, _ = b2.Write(raw[:128])
		out := ReshapeMultiBuffer(ctx, buf.MultiBuffer{b1, b2})
		buf.ReleaseMulti(out)
	})
	log.RegisterHandler(benchWarnLogHandler{})
	if debugAllocs <= reshapeAllocs {
		t.Fatalf("expected debug severity allocs (%v) > warning severity allocs (%v)", debugAllocs, reshapeAllocs)
	}

	// 3. Verify payload integrity under both Warning and Debug severities.
	for _, h := range []log.Handler{benchWarnLogHandler{}, benchDebugLogHandler{}} {
		log.RegisterHandler(h)
		b1 := buf.New()
		_, _ = b1.Write(raw)
		b2 := buf.New()
		_, _ = b2.Write(raw[:300])
		out := ReshapeMultiBuffer(ctx, buf.MultiBuffer{b1, b2})
		var joined bytes.Buffer
		for _, seg := range out {
			if seg.Len() > buf.Size-21 {
				buf.ReleaseMulti(out)
				t.Fatalf("reshaped segment length %d exceeds max %d", seg.Len(), buf.Size-21)
			}
			_, _ = joined.Write(seg.Bytes())
		}
		buf.ReleaseMulti(out)
		want := append(append([]byte(nil), raw...), raw[:300]...)
		if !bytes.Equal(joined.Bytes(), want) {
			t.Fatal("ReshapeMultiBuffer corrupted payload bytes")
		}
	}
	log.RegisterHandler(benchWarnLogHandler{})
}

func BenchmarkReshapeMultiBuffer(b *testing.B) {
	log.RegisterHandler(benchWarnLogHandler{})
	ctx := context.Background()
	raw := bytes.Repeat([]byte{0xcd}, int(buf.Size))
	copy(raw[4096:], TlsApplicationDataStart)

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		seg1 := buf.New()
		_, _ = seg1.Write(raw)
		seg2 := buf.New()
		_, _ = seg2.Write(raw[:256])
		out := ReshapeMultiBuffer(ctx, buf.MultiBuffer{seg1, seg2})
		buf.ReleaseMulti(out)
	}
}

func BenchmarkXtlsPadding(b *testing.B) {
	log.RegisterHandler(benchWarnLogHandler{})
	ctx := context.Background()
	seed := []uint32{900, 500, 900, 256}
	payload := bytes.Repeat([]byte{0xab}, 512)

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		in := buf.New()
		_, _ = in.Write(payload)
		out := XtlsPadding(in, CommandPaddingContinue, nil, true, ctx, seed)
		out.Release()
	}
}
