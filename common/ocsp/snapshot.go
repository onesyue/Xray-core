package ocsp

import (
	"crypto/x509"
	"os"
	"time"

	"github.com/xtls/xray-core/common/platform/filesystem"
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
	data, err := filesystem.ReadFile(path)
	if os.IsNotExist(err) {
		return CacheSnapshot{State: CacheMissing}
	}
	if err != nil {
		return CacheSnapshot{State: CacheUnreadable}
	}
	return inspectResponse(data, nil, nil, now)
}

func inspectResponse(data []byte, leaf, issuer *x509.Certificate, now time.Time) CacheSnapshot {
	s := CacheSnapshot{SizeBytes: len(data), State: CacheMalformed}
	resp, err := ocsp.ParseResponseForCert(data, leaf, issuer)
	if err != nil || resp.ThisUpdate.IsZero() ||
		(!resp.NextUpdate.IsZero() && !resp.NextUpdate.After(resp.ThisUpdate)) {
		return s
	}
	s.ThisUpdate, s.NextUpdate = resp.ThisUpdate, resp.NextUpdate
	switch {
	case now.Before(resp.ThisUpdate):
		s.State = CacheNotYetValid
	case resp.NextUpdate.IsZero():
		s.State = CacheNoNextUpdate
	case !now.Before(resp.NextUpdate):
		s.State = CacheExpired
	default:
		s.State = CacheFresh
	}
	return s
}
