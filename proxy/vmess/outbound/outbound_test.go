package outbound

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/proxy/vmess"
)

type timedRead struct {
	buf.Reader
	data string
	err  error
}

func (r timedRead) ReadMultiBufferTimeout(time.Duration) (buf.MultiBuffer, error) {
	if r.data == "" {
		return nil, r.err
	}
	return buf.MultiBuffer{buf.FromBytes([]byte(r.data))}, r.err
}

type firstWriter struct {
	writes int
	data   string
	err    error
}

func (w *firstWriter) WriteMultiBuffer(b buf.MultiBuffer) error {
	defer buf.ReleaseMulti(b)
	w.writes++
	w.data += b.String()
	return w.err
}

func TestFirstPayload(t *testing.T) {
	for _, tc := range []struct {
		data              string
		readErr, writeErr error
		eof               bool
		wantErr           error
	}{
		{"", nil, nil, false, nil},
		{"", buf.ErrReadTimeout, nil, false, nil},
		{"", io.EOF, nil, true, nil},
		{"last", io.EOF, nil, true, nil},
		{"last", io.EOF, io.ErrClosedPipe, false, io.ErrClosedPipe},
		{"payload", nil, nil, false, nil},
		{"", io.ErrUnexpectedEOF, nil, false, io.ErrUnexpectedEOF},
	} {
		w := &firstWriter{err: tc.writeErr}
		eof, err := writeFirstPayload(timedRead{data: tc.data, err: tc.readErr}, w)
		if err != tc.wantErr || eof != tc.eof || w.data != tc.data || (w.writes == 0) != (tc.data == "") {
			t.Fatal("incorrect first payload or termination")
		}
	}
}

func TestConcurrentSessionDiagnostics(t *testing.T) {
	ctx, snapshot := vmess.WithDiagnostics(context.Background())
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			child := session.ContextWithOutbounds(ctx, []*session.Outbound{{}})
			if new(Handler).Process(child, nil, nil) == nil {
				t.Error("invalid target accepted")
			}
			_ = snapshot()
		}()
	}
	wg.Wait()
	if snapshot() != (vmess.DiagnosticSnapshot{SessionsFailed: 16}) {
		t.Fatal("lost session counts")
	}
}
