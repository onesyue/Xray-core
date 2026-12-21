package proxy

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
)

func TestCopyRawConnCountedReportsEveryChunk(t *testing.T) {
	payload := bytes.Repeat([]byte{0x5a}, 2*rawCopyAccountingChunk+137)
	var dst bytes.Buffer
	var chunks []int64

	if err := copyRawConnCounted(context.Background(), &dst, bytes.NewReader(payload), nil, func(n int64) {
		chunks = append(chunks, n)
	}); err != nil {
		t.Fatalf("copyRawConnCounted() error = %v", err)
	}

	wantChunks := []int64{rawCopyAccountingChunk, rawCopyAccountingChunk, 137}
	if len(chunks) != len(wantChunks) {
		t.Fatalf("reported chunks = %v, want %v", chunks, wantChunks)
	}
	for i, want := range wantChunks {
		if chunks[i] != want {
			t.Fatalf("reported chunks[%d] = %d, want %d", i, chunks[i], want)
		}
	}
	if !bytes.Equal(dst.Bytes(), payload) {
		t.Fatal("chunked raw copy changed payload bytes")
	}
}

func TestCopyRawConnCountedAcceptsEmptySource(t *testing.T) {
	var dst bytes.Buffer
	if err := copyRawConnCounted(context.Background(), &dst, bytes.NewReader(nil), nil, nil); err != nil {
		t.Fatalf("copyRawConnCounted() empty source error = %v", err)
	}
}

func TestCopyRawConnCountedRefreshesRetunedChunkOnExistingCopy(t *testing.T) {
	want := []int{rawCopyAccountingChunk, 64 << 10, 256 << 10, rawCopyAccountingChunk, 17}
	total := 0
	for _, n := range want {
		total += n
	}
	payload := bytes.Repeat([]byte{0x7c}, total)
	var dst bytes.Buffer
	pacer := &recordingPacer{chunk: rawCopyAccountingChunk, dst: &dst, failAt: -1}
	var reported []int64
	err := copyRawConnCounted(context.Background(), &dst, bytes.NewReader(payload), pacer, func(n int64) {
		reported = append(reported, n)
		switch len(reported) {
		case 1:
			pacer.chunk = 64 << 10 // unlimited connection becomes rate-limited
		case 2:
			pacer.chunk = 256 << 10 // its fair share grows again
		case 3:
			pacer.chunk = 0 // restore the default accounting bound
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(pacer.charges) != len(want) {
		t.Fatalf("retuned copy charges = %v, want %v", pacer.charges, want)
	}
	for i, n := range want {
		if pacer.charges[i] != n || reported[i] != int64(n) {
			t.Fatalf("chunk %d: charged %d, reported %d, want %d", i, pacer.charges[i], reported[i], n)
		}
	}
	if !bytes.Equal(dst.Bytes(), payload) {
		t.Fatal("retuning the chunk changed the copied payload")
	}
}

// recordingPacer records every charge together with how many bytes the
// destination already held when the charge arrived, which is what proves the
// "pay after copy" contract rather than a budget reserved up front.
type recordingPacer struct {
	chunk   int
	dst     *bytes.Buffer
	charges []int
	dstAt   []int
	failAt  int // charge index that returns failErr; -1 never fails
	failErr error
}

func (p *recordingPacer) SpliceChunkBytes() int { return p.chunk }

func (p *recordingPacer) ChargeSplice(_ context.Context, n int) error {
	p.charges = append(p.charges, n)
	p.dstAt = append(p.dstAt, p.dst.Len())
	if p.failAt >= 0 && len(p.charges)-1 == p.failAt {
		return p.failErr
	}
	return nil
}

func TestCopyRawConnCountedChargesThePacerPerChunkAfterTheCopy(t *testing.T) {
	const chunk = 64 << 10
	payload := bytes.Repeat([]byte{0x33}, 3*chunk+5)
	var dst bytes.Buffer
	pacer := &recordingPacer{chunk: chunk, dst: &dst, failAt: -1}
	var reported []int64

	if err := copyRawConnCounted(context.Background(), &dst, bytes.NewReader(payload), pacer, func(n int64) {
		reported = append(reported, n)
	}); err != nil {
		t.Fatalf("copyRawConnCounted() error = %v", err)
	}

	// The pacer's chunk bounds the loop, not the 1 MiB accounting default:
	// that is what keeps one charge inside the pacer's wait budget.
	wantCharges := []int{chunk, chunk, chunk, 5}
	if len(pacer.charges) != len(wantCharges) {
		t.Fatalf("charges = %v, want %v", pacer.charges, wantCharges)
	}
	total := 0
	for i, want := range wantCharges {
		if pacer.charges[i] != want {
			t.Fatalf("charges[%d] = %d, want %d", i, pacer.charges[i], want)
		}
		total += want
		if pacer.dstAt[i] != total {
			t.Fatalf("charge %d arrived with %d bytes copied, want %d: the pacer must be charged after the chunk moved, not before", i, pacer.dstAt[i], total)
		}
		if reported[i] != int64(want) {
			t.Fatalf("accounting chunk[%d] = %d, want %d: accounting and pacing must see the same chunks", i, reported[i], want)
		}
	}
	if total != len(payload) {
		t.Fatalf("charged %d bytes in total, want %d", total, len(payload))
	}
	if !bytes.Equal(dst.Bytes(), payload) {
		t.Fatal("paced raw copy changed payload bytes")
	}
}

func TestCopyRawConnCountedClampsThePacerChunkToTheAccountingChunk(t *testing.T) {
	for name, chunk := range map[string]int{
		"larger-than-accounting": 4 * rawCopyAccountingChunk,
		"zero-means-default":     0,
		"negative-means-default": -1,
	} {
		t.Run(name, func(t *testing.T) {
			payload := bytes.Repeat([]byte{0x44}, rawCopyAccountingChunk+1)
			var dst bytes.Buffer
			pacer := &recordingPacer{chunk: chunk, dst: &dst, failAt: -1}
			if err := copyRawConnCounted(context.Background(), &dst, bytes.NewReader(payload), pacer, nil); err != nil {
				t.Fatalf("copyRawConnCounted() error = %v", err)
			}
			want := []int{rawCopyAccountingChunk, 1}
			if len(pacer.charges) != len(want) || pacer.charges[0] != want[0] || pacer.charges[1] != want[1] {
				t.Fatalf("charges = %v, want %v: a pacer may shrink the chunk but never grow it past the accounting bound", pacer.charges, want)
			}
		})
	}
}

// A pacing failure is the same event as a buffered-path limiter failure: the
// copy stops and the error reaches the caller, so the connection is torn down
// instead of continuing unmetered.
func TestCopyRawConnCountedFailsClosedWhenTheChargeIsRefused(t *testing.T) {
	const chunk = 16 << 10
	payload := bytes.Repeat([]byte{0x55}, 4*chunk)
	var dst bytes.Buffer
	refused := errors.New("ceiling refused")
	pacer := &recordingPacer{chunk: chunk, dst: &dst, failAt: 1, failErr: refused}
	var reported int64

	err := copyRawConnCounted(context.Background(), &dst, bytes.NewReader(payload), pacer, func(n int64) {
		reported += n
	})
	if !errors.Is(err, refused) {
		t.Fatalf("copyRawConnCounted() error = %v, want the pacer's error", err)
	}
	if len(pacer.charges) != 2 {
		t.Fatalf("pacer saw %d charges after refusing the second, want exactly 2 (the loop must stop)", len(pacer.charges))
	}
	if dst.Len() != 2*chunk {
		t.Fatalf("destination holds %d bytes after the refused charge, want %d: no further chunk may be copied", dst.Len(), 2*chunk)
	}
	if reported != int64(dst.Len()) {
		t.Fatalf("accounting reported %d bytes, destination holds %d: every copied byte is still billed even when the copy is torn down", reported, dst.Len())
	}
}

type discardReadFromSink struct {
	total int64
	buf   []byte
}

func (s *discardReadFromSink) ReadFrom(r io.Reader) (int64, error) {
	var copied int64
	for {
		n, err := r.Read(s.buf)
		copied += int64(n)
		s.total += int64(n)
		if err == io.EOF {
			return copied, nil
		}
		if err != nil {
			return copied, err
		}
	}
}

func TestCopyRawConnCounted4MiBQuantumAndZeroChunkAlloc(t *testing.T) {
	if rawCopyAccountingChunk != 4<<20 {
		t.Fatalf("rawCopyAccountingChunk = %d, want %d (4 MiB)", rawCopyAccountingChunk, 4<<20)
	}

	const payloadSize = 2*rawCopyAccountingChunk + (512 << 10)
	payload := bytes.Repeat([]byte{0xa5}, payloadSize)
	reader := bytes.NewReader(payload)
	sink := &discardReadFromSink{buf: make([]byte, 64<<10)}

	var chunks []int64
	if err := copyRawConnCounted(context.Background(), sink, reader, nil, func(n int64) {
		chunks = append(chunks, n)
	}); err != nil {
		t.Fatalf("copyRawConnCounted() 4 MiB transfer error = %v", err)
	}
	wantChunks := []int64{4 << 20, 4 << 20, 512 << 10}
	if len(chunks) != len(wantChunks) {
		t.Fatalf("chunks = %v, want %v", chunks, wantChunks)
	}
	for i, want := range wantChunks {
		if chunks[i] != want {
			t.Fatalf("chunks[%d] = %d, want %d", i, chunks[i], want)
		}
	}
	if sink.total != payloadSize {
		t.Fatalf("total copied = %d, want %d", sink.total, payloadSize)
	}

	// Verify hoisted io.LimitedReader incurs at most 1 setup allocation regardless of chunk count.
	allocs := testing.AllocsPerRun(20, func() {
		reader.Reset(payload)
		sink.total = 0
		if err := copyRawConnCounted(context.Background(), sink, reader, nil, nil); err != nil {
			t.Fatal(err)
		}
	})
	if allocs > 1 {
		t.Fatalf("copyRawConnCounted allocs across 3 chunks = %.1f, want <= 1 (hoisted LimitedReader)", allocs)
	}
}

func TestCopyRawConnCountedAcceptsPipeAndLoopbackTCPConn(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	msg := []byte("quickack-pipe-safe")
	go func() {
		_, _ = c1.Write(msg)
		_ = c1.Close()
	}()
	var pipeDst bytes.Buffer
	if err := copyRawConnCounted(context.Background(), &pipeDst, c2, nil, nil); err != nil {
		t.Fatalf("copyRawConnCounted over net.Pipe() error = %v", err)
	}
	if !bytes.Equal(pipeDst.Bytes(), msg) {
		t.Fatalf("pipe copy got %q, want %q", pipeDst.Bytes(), msg)
	}

	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("ListenTCP: %v", err)
	}
	defer ln.Close()

	go func() {
		cli, dialErr := net.DialTCP("tcp4", nil, ln.Addr().(*net.TCPAddr))
		if dialErr != nil {
			return
		}
		_, _ = cli.Write(msg)
		_ = cli.Close()
	}()

	srv, err := ln.AcceptTCP()
	if err != nil {
		t.Fatalf("AcceptTCP: %v", err)
	}
	defer srv.Close()

	var tcpDst bytes.Buffer
	if err := copyRawConnCounted(context.Background(), &tcpDst, srv, nil, nil); err != nil {
		t.Fatalf("copyRawConnCounted over *net.TCPConn error = %v", err)
	}
	if !bytes.Equal(tcpDst.Bytes(), msg) {
		t.Fatalf("tcp copy got %q, want %q", tcpDst.Bytes(), msg)
	}
}
