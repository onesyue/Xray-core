package ocsp

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/crypto/ocsp"
)

type testIssuer struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newTestIssuer(t *testing.T) testIssuer {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "测试颁发者"},
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return testIssuer{cert, key}
}

func (ca testIssuer) response(t *testing.T, this, next time.Time) []byte {
	t.Helper()
	data, err := ocsp.CreateResponse(ca.cert, ca.cert, ocsp.Response{
		SerialNumber: big.NewInt(2), Status: ocsp.Good, ThisUpdate: this, NextUpdate: next,
	}, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestSnapshotCache(t *testing.T) {
	ca := newTestIssuer(t)
	start := time.Unix(1800000000, 0).UTC()
	end := start.Add(time.Hour)
	data := ca.response(t, start, end)
	dir := t.TempDir()
	path := filepath.Join(dir, "private.ocsp")
	if got := SnapshotCache(path, start); got != (CacheSnapshot{State: CacheMissing}) {
		t.Fatalf("空缓存状态错误，得到 %v", got)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("读取快照不应创建文件")
	}
	if got := SnapshotCache(dir, start); got.State != CacheUnreadable {
		t.Fatalf("读取错误未区分，得到 %v", got)
	}
	for _, tc := range []struct {
		name string
		data []byte
		now  time.Time
		want CacheState
	}{
		{"空响应", nil, start, CacheMalformed},
		{"截断", data[:len(data)-1], start, CacheMalformed},
		{"空有效期", ca.response(t, start, start), start, CacheMalformed},
		{"时间倒置", ca.response(t, end, start), start, CacheMalformed},
		{"无到期时间且未生效", ca.response(t, end, time.Time{}), start, CacheNotYetValid},
		{"尚未生效", data, start.Add(-time.Nanosecond), CacheNotYetValid},
		{"刚生效", data, start, CacheFresh},
		{"即将过期", data, end.Add(-time.Nanosecond), CacheFresh},
		{"刚过期", data, end, CacheExpired},
		{"未指定下次更新时间", ca.response(t, start, time.Time{}), end, CacheNoNextUpdate},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, tc.data, 0o600); err != nil {
				t.Fatal(err)
			}
			got := SnapshotCache(path, tc.now)
			if got.State != tc.want || got.SizeBytes != len(tc.data) {
				t.Fatalf("期望状态 %s，得到 %v", tc.want, got)
			}
			if tc.want == CacheFresh && (!got.ThisUpdate.Equal(start) || !got.NextUpdate.Equal(end)) {
				t.Fatal("快照时间范围错误")
			}
			if after, err := os.ReadFile(path); err != nil || !bytes.Equal(after, tc.data) {
				t.Fatal("读取快照改变了缓存")
			}
		})
	}
}
