package ocsp

import (
	"bytes"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/platform/filesystem"
	"golang.org/x/crypto/ocsp"
)

// Keep file handles closed during replacement on platforms where an open
// reader prevents a rename. Never hold this lock across an OCSP request.
var cacheFiles sync.RWMutex

// Serialize the final comparison and replacement without blocking cache hits
// while the competing response is being verified.
var cachePublish sync.Mutex

// Both URLs come from the leaf certificate. Bound each download, including
// redirects and body reads, even when the server never finishes its response.
var ocspClient = &http.Client{Timeout: 15 * time.Second}

const maxDownloadBytes = 1 << 20

func readCacheFile(path string) ([]byte, error) {
	cacheFiles.RLock()
	defer cacheFiles.RUnlock()
	return filesystem.ReadFile(path)
}

// GetOCSPForFile checks a single response's encoding and time window without
// authenticating it against an issuer.
func GetOCSPForFile(path string) ([]byte, error) {
	return readCache(path, nil, nil)
}

func readCache(path string, leaf, issuer *x509.Certificate) ([]byte, error) {
	data, err := readCacheFile(path)
	if err != nil {
		return nil, err
	}
	return validateResponse(data, leaf, issuer)
}

func validateResponse(data []byte, leaf, issuer *x509.Certificate) ([]byte, error) {
	s := parseResponse(data, leaf, issuer)
	if err := s.validateAt(time.Now()); err != nil {
		return nil, err
	}
	return data, nil
}

func (s CacheSnapshot) validateAt(now time.Time) error {
	state := s.stateAt(now)
	// nextUpdate is optional. Preserve responses without an explicit expiry.
	if state != CacheFresh && state != CacheNoNextUpdate {
		return errors.New("OCSP 响应校验失败，", string(state))
	}
	return nil
}

func CheckOCSPFileIsNotExist(path string) bool {
	_, err := os.Stat(path)
	if err != nil {
		return os.IsNotExist(err)
	}
	return false
}

// GetOCSPStapling keeps cache hits offline. A leaf selects the matching serial.
// Supplying its issuer also enables signature verification on cache hits.
func GetOCSPStapling(cert [][]byte, path string) ([]byte, error) {
	if len(cert) == 0 {
		return GetOCSPForFile(path)
	}
	leaf, issuer, err := parseChain(cert)
	if err != nil {
		return nil, err
	}
	if data, err := readCache(path, leaf, issuer); err == nil {
		return data, nil
	}
	return fetchResponse(leaf, issuer, &path)
}

// Publish only complete responses. Readers can keep using the previous file
// while a refresh is in progress, even if the write or rename fails.
func writeCache(path string, data []byte, leaf, issuer *x509.Certificate) ([]byte, error) {
	incoming := parseResponse(data, leaf, issuer)
	if err := incoming.validateAt(time.Now()); err != nil {
		return nil, err
	}
	// Match os.Create for new files and respect tighter existing permissions.
	mode := os.FileMode(0o666)
	if info, err := os.Lstat(path); err == nil && info.Mode().IsRegular() {
		mode = info.Mode().Perm()
	}
	tmp := filepath.Join(filepath.Dir(path), ".ocsp-"+rand.Text())
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return nil, err
	}
	defer os.Remove(tmp)
	_, writeErr := f.Write(data)
	closeErr := f.Close()
	if writeErr != nil {
		return nil, writeErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	cachePublish.Lock()
	defer cachePublish.Unlock()
	// Another refresh may have finished during the request. Compare signed
	// update times, not file timestamps or the length of the validity window.
	if cached, err := readCacheFile(path); err == nil {
		current := parseResponse(cached, leaf, issuer)
		if current.ThisUpdate.After(incoming.ThisUpdate) && current.validateAt(time.Now()) == nil {
			return cached, nil
		}
	}
	// Staging the file and waiting for the lock can cross nextUpdate.
	cacheFiles.Lock()
	defer cacheFiles.Unlock()
	if err := incoming.validateAt(time.Now()); err != nil {
		return nil, err
	}
	if err := os.Rename(tmp, path); err != nil {
		return nil, err
	}
	return data, nil
}

func GetOCSPForCert(cert [][]byte) ([]byte, error) {
	leaf, issuer, err := parseChain(cert)
	if err != nil {
		return nil, err
	}
	return fetchResponse(leaf, issuer, nil)
}

func parseChain(cert [][]byte) (leaf, issuer *x509.Certificate, err error) {
	bundle := new(bytes.Buffer)
	for _, derBytes := range cert {
		err := pem.Encode(bundle, &pem.Block{Type: "CERTIFICATE", Bytes: derBytes})
		if err != nil {
			return nil, nil, err
		}
	}
	certificates, err := parsePEMBundle(bundle.Bytes())
	if err != nil {
		return nil, nil, err
	}
	if len(certificates) > 1 {
		issuer = certificates[1]
	}
	return certificates[0], issuer, nil
}

func fetchResponse(issuedCert, issuerCert *x509.Certificate, cachePath *string) ([]byte, error) {
	if len(issuedCert.OCSPServer) == 0 {
		return nil, errors.New("证书未指定 OCSP 服务器")
	}
	if issuerCert == nil {
		if len(issuedCert.IssuingCertificateURL) == 0 {
			return nil, errors.New("证书未指定颁发者证书地址")
		}
		resp, errC := ocspClient.Get(issuedCert.IssuingCertificateURL[0])
		if errC != nil {
			return nil, errors.New("获取颁发者证书失败")
		}
		issuerBytes, errC := readDownload(resp, "获取颁发者证书")
		if errC != nil {
			return nil, errC
		}

		issuerCert, errC = x509.ParseCertificate(issuerBytes)
		if errC != nil {
			return nil, errors.New(errC)
		}
	}

	ocspReq, err := ocsp.CreateRequest(issuedCert, issuerCert, nil)
	if err != nil {
		return nil, err
	}
	reader := bytes.NewReader(ocspReq)
	resp, err := ocspClient.Post(issuedCert.OCSPServer[0], "application/ocsp-request", reader)
	if err != nil {
		return nil, errors.New("请求 OCSP 响应失败")
	}
	ocspResBytes, err := readDownload(resp, "请求 OCSP 响应")
	if err != nil {
		return nil, err
	}
	if cachePath != nil {
		return writeCache(*cachePath, ocspResBytes, issuedCert, issuerCert)
	}
	return validateResponse(ocspResBytes, issuedCert, issuerCert)
}

func readDownload(resp *http.Response, operation string) ([]byte, error) {
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, errors.New(operation, "失败，状态码为 ", resp.StatusCode)
	}
	// Read one extra byte so an oversized response cannot pass as a valid prefix.
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxDownloadBytes+1))
	if err != nil {
		return nil, errors.New(err)
	}
	if len(data) > maxDownloadBytes {
		return nil, errors.New(operation, "失败，数据超过大小限制")
	}
	return data, nil
}

// parsePEMBundle parses a certificate bundle from top to bottom and returns
// a slice of x509 certificates. This function will error if no certificates are found.
func parsePEMBundle(bundle []byte) ([]*x509.Certificate, error) {
	var certificates []*x509.Certificate
	var certDERBlock *pem.Block

	for {
		certDERBlock, bundle = pem.Decode(bundle)
		if certDERBlock == nil {
			break
		}

		if certDERBlock.Type == "CERTIFICATE" {
			cert, err := x509.ParseCertificate(certDERBlock.Bytes)
			if err != nil {
				return nil, err
			}
			certificates = append(certificates, cert)
		}
	}

	if len(certificates) == 0 {
		return nil, errors.New("证书链中没有证书")
	}

	return certificates, nil
}
