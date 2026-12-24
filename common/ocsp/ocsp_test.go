package ocsp

import (
	"bytes"
	"crypto/rand"
	"crypto/x509"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/common/platform/filesystem"
)

func (ca testIssuer) chain(t *testing.T, url string, serial int64) [][]byte {
	t.Helper()
	leaf := &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		NotBefore:             ca.cert.NotBefore,
		NotAfter:              ca.cert.NotAfter,
		OCSPServer:            []string{url + "/ocsp"},
		IssuingCertificateURL: []string{url + "/issuer"},
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, ca.cert, &ca.key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	return [][]byte{der, ca.cert.Raw}
}

func TestInvalidCertificateChain(t *testing.T) {
	ca := newTestIssuer(t)
	chain := ca.chain(t, "http://invalid.test", 2)
	path := filepath.Join(t.TempDir(), "cache")
	now := time.Now()
	fresh := ca.response(t, now.Add(-time.Minute), now.Add(time.Hour))
	if err := os.WriteFile(path, fresh, 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := GetOCSPForCert(nil); err == nil || got != nil {
		t.Fatal("空证书链不应发起请求")
	}
	if got, err := GetOCSPStapling(nil, path); err != nil || !bytes.Equal(got, fresh) {
		t.Fatalf("未提供证书链时读取缓存失败，错误为 %v", err)
	}
	for _, tc := range []struct {
		name  string
		chain [][]byte
	}{
		{"空叶证书", [][]byte{nil, chain[1]}},
		{"截断叶证书", [][]byte{chain[0][:len(chain[0])-1]}},
		{"空颁发者", [][]byte{chain[0], nil}},
		{"损坏的颁发者", [][]byte{chain[0], {0x30, 0x00}}},
		{"尾部证书损坏", [][]byte{chain[0], chain[1], {0x30}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := GetOCSPStapling(tc.chain, path); err == nil || got != nil {
				t.Fatal("无效证书链不应命中缓存")
			}
		})
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestOCSPDownloadTimeout(t *testing.T) {
	ca := newTestIssuer(t)
	chain := ca.chain(t, "http://invalid.test", 2)
	for _, tc := range []struct {
		name   string
		chain  [][]byte
		method string
	}{
		{"颁发者证书", chain[:1], http.MethodGet},
		{"OCSP 响应", chain, http.MethodPost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				saved := ocspClient
				defer func() { ocspClient = saved }()
				cancelled := false
				transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
					if r.Body != nil {
						r.Body.Close()
					}
					if r.Method != tc.method {
						t.Errorf("请求方法为 %s，期望 %s", r.Method, tc.method)
					}
					select {
					case <-r.Context().Done():
						cancelled = true
						return nil, r.Context().Err()
					case <-time.After(time.Minute):
						return nil, io.ErrUnexpectedEOF
					}
				})
				ocspClient = &http.Client{Transport: transport, Timeout: saved.Timeout}
				if got, err := GetOCSPForCert(tc.chain); err == nil || got != nil || !cancelled {
					t.Fatal("超时请求未取消")
				}
			})
		})
	}
}

func TestOCSPDownloadSize(t *testing.T) {
	body := make([]byte, maxDownloadBytes+2)
	read := func(r io.Reader) ([]byte, error) {
		return readDownload(&http.Response{
			StatusCode:    http.StatusOK,
			Body:          io.NopCloser(r),
			ContentLength: -1,
		}, "请求 OCSP 响应")
	}
	if got, err := read(bytes.NewReader(body[:maxDownloadBytes])); err != nil || len(got) != maxDownloadBytes {
		t.Fatalf("上限处读取失败，长度为 %d，错误为 %v", len(got), err)
	}
	r := bytes.NewReader(body)
	if got, err := read(r); err == nil || got != nil || r.Len() != 1 {
		t.Fatalf("超限后应立即停止读取，剩余 %d 字节，错误为 %v", r.Len(), err)
	}
}

func TestGetOCSPStaplingRefresh(t *testing.T) {
	ca := newTestIssuer(t)
	now := time.Now()
	fresh := ca.response(t, now.Add(-time.Minute), now.Add(time.Hour))
	var requests, issuerRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/issuer" {
			issuerRequests.Add(1)
			w.Write(ca.cert.Raw)
			return
		}
		if r.Method != http.MethodPost || r.URL.Path != "/ocsp" || r.Header.Get("Content-Type") != "application/ocsp-request" {
			t.Error("OCSP 请求格式发生变化")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		requests.Add(1)
		w.Write(fresh)
	}))
	defer server.Close()
	chain := ca.chain(t, server.URL, 2)
	if got, err := GetOCSPForCert(chain[:1]); err != nil || !bytes.Equal(got, fresh) {
		t.Fatalf("下载颁发者证书后获取响应失败，错误为 %v", err)
	}
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"无缓存", nil},
		{"已过期", ca.response(t, now.Add(-2*time.Hour), now.Add(-time.Hour))},
		{"更新但尚未生效", ca.response(t, now.Add(time.Minute), now.Add(time.Hour))},
		{"格式错误", []byte("无效响应")},
		{"错误签名", newTestIssuer(t).response(t, now.Add(-time.Second), now.Add(time.Hour))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "cache")
			if tc.data != nil {
				if err := os.WriteFile(path, tc.data, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			before, issuers := requests.Load(), issuerRequests.Load()
			for _, cert := range [][][]byte{chain, chain, chain[:1]} {
				got, err := GetOCSPStapling(cert, path)
				if err != nil || !bytes.Equal(got, fresh) {
					t.Fatalf("未返回完整有效的响应，错误为 %v", err)
				}
				got[0] ^= 1
			}
			if requests.Load()-before != 1 || issuerRequests.Load() != issuers {
				t.Fatal("刷新后应直接命中缓存")
			}
			if got, err := GetOCSPForFile(path); err != nil || !bytes.Equal(got, fresh) {
				t.Fatalf("缓存读回失败，错误为 %v", err)
			}
		})
	}
}

func TestInvalidOCSPResponsePreservesCache(t *testing.T) {
	ca := newTestIssuer(t)
	now := time.Now()
	start, end := now.Add(-time.Hour), now.Add(time.Hour)
	expired := ca.response(t, start, now.Add(-time.Minute))
	valid := ca.response(t, start, end)
	for _, tc := range []struct {
		name   string
		code   int
		serial int64
		body   []byte
	}{
		{"非成功状态", http.StatusServiceUnavailable, 2, valid},
		{"空响应", http.StatusOK, 2, nil},
		{"格式错误", http.StatusOK, 2, []byte("无效响应")},
		{"截断响应", http.StatusOK, 2, valid[:len(valid)-1]},
		{"多余数据", http.StatusOK, 2, append(bytes.Clone(valid), 0)},
		{"过期", http.StatusOK, 2, expired},
		{"未生效", http.StatusOK, 2, ca.response(t, end, end.Add(time.Hour))},
		{"序列号不匹配", http.StatusOK, 3, valid},
		{"签名不匹配", http.StatusOK, 2, newTestIssuer(t).response(t, start, end)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.code)
				w.Write(tc.body)
			}))
			defer server.Close()
			chain := ca.chain(t, server.URL, tc.serial)
			path := filepath.Join(t.TempDir(), "cache")
			if err := os.WriteFile(path, expired, 0o600); err != nil {
				t.Fatal(err)
			}
			if got, err := GetOCSPForFile(path); err == nil || got != nil {
				t.Fatal("不应返回过期文件")
			}
			if got, err := GetOCSPStapling(chain, path); err == nil || got != nil {
				t.Fatal("不应返回无效的响应")
			}
			if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, expired) {
				t.Fatal("刷新失败不应覆盖或删除原文件")
			}
		})
	}
}

func TestLateRefreshKeepsNewerCache(t *testing.T) {
	ca := newTestIssuer(t)
	now := time.Now()
	older := ca.response(t, now.Add(-time.Hour), now.Add(2*time.Hour))
	newer := ca.response(t, now.Add(-time.Minute), now.Add(time.Hour))
	started, release := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-release:
			w.Write(older)
		case <-r.Context().Done():
		}
	}))
	defer server.Close()
	chain := ca.chain(t, server.URL, 2)
	path := filepath.Join(t.TempDir(), "cache")
	done := make(chan struct{})
	go func() {
		defer close(done)
		got, err := GetOCSPStapling(chain, path)
		if err != nil || !bytes.Equal(got, newer) {
			t.Errorf("late refresh returned stale data or failed: %v", err)
		}
	}()
	select {
	case <-started:
	case <-done:
		t.Fatal("refresh returned before contacting the responder")
	}
	// A different refresh wins while this request is still in flight.
	err := os.WriteFile(path, newer, 0o600)
	close(release)
	<-done
	if err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, newer) {
		t.Fatalf("late refresh replaced the newer cache: %v", err)
	}
}

func TestExpiryDuringCacheReplacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ca := newTestIssuer(t)
		now := time.Now()
		data := ca.response(t, now.Add(-time.Minute), now.Add(time.Second))
		path := filepath.Join(t.TempDir(), "cache")
		original := []byte("previous")
		if err := os.WriteFile(path, original, 0o600); err != nil {
			t.Fatal(err)
		}
		// Advance the clock to nextUpdate during the final cache read.
		open := filesystem.NewFileReader
		defer func() { filesystem.NewFileReader = open }()
		filesystem.NewFileReader = func(path string) (io.ReadCloser, error) {
			time.Sleep(time.Second)
			return open(path)
		}
		if got, err := writeCache(path, data, nil, ca.cert); err == nil || got != nil {
			t.Fatal("published a response at nextUpdate")
		}
		if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, original) {
			t.Fatalf("expired response replaced the previous file: %v", err)
		}
	})
}

func TestConcurrentCacheReplacement(t *testing.T) {
	ca := newTestIssuer(t)
	now := time.Now()
	a := ca.response(t, now.Add(-time.Minute), now.Add(time.Hour))
	b := ca.response(t, now.Add(-time.Minute), now.Add(2*time.Hour))
	dir := t.TempDir()
	path := filepath.Join(dir, "cache")
	if err := os.WriteFile(path, a, 0o600); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for _, response := range [][]byte{a, b} {
		wg.Go(func() {
			for range 20 {
				if _, err := writeCache(path, response, nil, ca.cert); err != nil {
					t.Error(err)
					return
				}
			}
		})
		wg.Go(func() {
			for range 50 {
				got, err := GetOCSPForFile(path)
				if err != nil || (!bytes.Equal(got, a) && !bytes.Equal(got, b)) {
					t.Errorf("并发读取未获得完整的缓存，错误为 %v", err)
					return
				}
				if SnapshotCache(path, now).State != CacheFresh {
					t.Error("并发读取快照失败")
					return
				}
			}
		})
	}
	wg.Wait()
	after, err := os.Stat(path)
	if err != nil || after.Mode().Perm() != before.Mode().Perm() {
		t.Fatal("并发替换改变了缓存权限")
	}
	// A directory cannot be replaced by a file, even when running as root.
	target := filepath.Join(dir, "directory")
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := writeCache(target, a, nil, ca.cert); err == nil {
		t.Fatal("替换目录应返回错误")
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 2 {
		t.Fatal("缓存目录中有残留文件")
	}
}
