package ocsp

import (
	"crypto/x509"
	"os"
	"time"

	"golang.org/x/crypto/ocsp"
)

// CacheState describes the response's validity interval, not the revocation
// status of the certificate.
type CacheState string

const (
	CacheMissing      CacheState = "不存在"
	CacheUnreadable   CacheState = "读取失败"
	CacheMalformed    CacheState = "响应无效"
	CacheNotYetValid  CacheState = "尚未生效"
	CacheExpired      CacheState = "已过期"
	CacheNoNextUpdate CacheState = "未指定下次更新时间"
	CacheFresh        CacheState = "有效期内"
)

// CacheSnapshot contains no path, certificate identifiers, or response bytes.
type CacheSnapshot struct {
	State      CacheState
	SizeBytes  int
	ThisUpdate time.Time
	NextUpdate time.Time
}

// SnapshotCache inspects a single cached response at now without refreshing it.
// It checks encoding and freshness only, without an issuer or a trust decision.
func SnapshotCache(path string, now time.Time) CacheSnapshot {
	data, err := readCacheFile(path)
	if os.IsNotExist(err) {
		return CacheSnapshot{State: CacheMissing}
	}
	if err != nil {
		return CacheSnapshot{State: CacheUnreadable}
	}
	s := parseResponse(data, nil, nil)
	s.State = s.stateAt(now)
	return s
}

func parseResponse(data []byte, leaf, issuer *x509.Certificate) CacheSnapshot {
	s := CacheSnapshot{SizeBytes: len(data)}
	resp, err := ocsp.ParseResponseForCert(data, leaf, issuer)
	if err != nil || len(resp.Signature) == 0 || resp.ThisUpdate.IsZero() ||
		(!resp.NextUpdate.IsZero() && !resp.NextUpdate.After(resp.ThisUpdate)) {
		return s
	}
	s.ThisUpdate, s.NextUpdate = resp.ThisUpdate, resp.NextUpdate
	return s
}

func (s CacheSnapshot) stateAt(now time.Time) CacheState {
	switch {
	case s.ThisUpdate.IsZero():
		return CacheMalformed
	case now.Before(s.ThisUpdate):
		return CacheNotYetValid
	case s.NextUpdate.IsZero():
		return CacheNoNextUpdate
	case !now.Before(s.NextUpdate):
		return CacheExpired
	default:
		return CacheFresh
	}
}
