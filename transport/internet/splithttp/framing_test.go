package splithttp

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/xtls/xray-core/common/signal/done"
)

func testHandler() *requestHandler {
	config := &Config{
		XPaddingBytes:       &RangeConfig{From: 1, To: 1},
		ScMaxEachPostBytes:  &RangeConfig{From: 3, To: 3},
		UplinkDataPlacement: PlacementAuto,
		UplinkDataKey:       "Frame",
	}
	return &requestHandler{config: config, ln: &Listener{config: config}, path: "/", sessionMu: &sync.Mutex{}}
}

func TestRejectInvalidFramesBeforeSession(t *testing.T) {
	SetDiagnosticsEnabled(true)
	defer SetDiagnosticsEnabled(false)
	before := Diagnostics()
	for _, tc := range []struct {
		seq, header, cookie, data string
		status, remaining         int
		unknown                   bool
	}{
		{"0", "?", "", "", 400, 0, false},
		{"0", "", "?", "", 400, 0, false},
		{"0", "YWI", "Y2Q", "x", 413, 1, false},
		{"0", "YWI", "", "xy", 413, 2, false},
		{"0", "YWI", "", "xyz", 413, 1, true},
		{"bad", "", "", "", 500, 0, false},
		{"0", "YQ", "Yg", "c", 200, 0, false},
	} {
		handler := testHandler()
		body := strings.NewReader(tc.data)
		req := httptest.NewRequest("POST", "/session/"+tc.seq+"?x_padding=X", body)
		req.RemoteAddr = ""
		if tc.unknown {
			req.ContentLength = -1
		}
		req.Header.Set("Frame-0", tc.header)
		if tc.cookie != "" {
			req.AddCookie(&http.Cookie{Name: "Frame_0", Value: tc.cookie})
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)
		if response.Code != tc.status || body.Len() != tc.remaining {
			t.Fatalf("status %d, unread %d, want %d/%d", response.Code, body.Len(), tc.status, tc.remaining)
		}
		v, ok := handler.sessions.Load("session")
		if ok != (tc.status == 200) {
			t.Fatal("session allocation did not follow validation")
		}
		if ok {
			session := v.(*httpSession)
			session.isFullyConnected.Close()
			b := make([]byte, 3)
			if _, err := io.ReadFull(session.uploadQueue, b); err != nil || string(b) != "abc" {
				t.Fatal("invalid payload at exact limit")
			}
			session.uploadQueue.Close()
		}
	}
	if Diagnostics().FramingErrors != before.FramingErrors+6 {
		t.Fatal("frame rejection not counted")
	}
}

func TestSessionIdleClose(t *testing.T) {
	SetDiagnosticsEnabled(true)
	defer SetDiagnosticsEnabled(false)
	before := Diagnostics()
	synctest.Test(t, func(t *testing.T) {
		handler := testHandler()
		idle := handler.upsertSession("idle")
		active := handler.upsertSession("active")
		active.isFullyConnected.Close()
		<-idle.uploadQueue.closed.Wait()
		if _, ok := handler.sessions.Load("idle"); ok || active.uploadQueue.closed.Done() {
			t.Fatal("invalid session cleanup")
		}
		active.uploadQueue.Close()
	})
	if Diagnostics().IdleCloses != before.IdleCloses+1 {
		t.Fatal("idle close not recorded")
	}
}

func TestUploadQueueCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := NewUploadQueue(1)
		defer q.Close()
		if err := q.Push(Packet{Payload: []byte("a")}); err != nil {
			t.Fatal("initial push failed")
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		result := make(chan error, 1)
		reader := &httpServerConn{Instance: done.New(), Reader: strings.NewReader("b")}
		go func() { result <- q.push(ctx, Packet{Reader: reader}) }()
		synctest.Wait()
		cancel()
		if !errors.Is(<-result, context.Canceled) {
			t.Fatal("blocked producer ignored cancellation")
		}
		b := make([]byte, 1)
		if _, err := q.Read(b); err != nil || string(b) != "a" {
			t.Fatal("canceled reader displaced packet")
		}
		if err := q.Push(Packet{Reader: reader}); err != nil {
			t.Fatal("reader slot leaked")
		}
		if _, err := q.Read(b); err != nil || string(b) != "b" {
			t.Fatal("reader not activated")
		}
	})
}

func TestConcurrentUploadReads(t *testing.T) {
	const count = 32
	q := NewUploadQueue(count)
	defer q.Close()
	for i := count - 1; i >= 0; i-- {
		if err := q.Push(Packet{Seq: uint64(i), Payload: []byte{byte(i)}}); err != nil {
			t.Fatal("push failed")
		}
	}
	var wg sync.WaitGroup
	var values [count]byte
	for i := range values {
		wg.Go(func() {
			if n, err := q.Read(values[i : i+1]); n != 1 || err != nil {
				t.Error("lost packet")
			}
		})
	}
	wg.Wait()
	var seen [count]bool
	for _, v := range values {
		if v >= count || seen[v] {
			t.Fatal("unexpected or duplicate packet")
		}
		seen[v] = true
	}
}
