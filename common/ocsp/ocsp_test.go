package ocsp

import (
	"bytes"
	"crypto/rand"
	"crypto/x509"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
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
		{"格式错误", []byte("无效响应")},
		{"错误签名", newTestIssuer(t).response(t, now.Add(-time.Minute), now.Add(time.Hour))},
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
				if err := writeCache(path, response); err != nil {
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
	if err := writeCache(target, a); err == nil {
		t.Fatal("替换目录应返回错误")
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 2 {
		t.Fatal("缓存目录中有残留文件")
	}
}
