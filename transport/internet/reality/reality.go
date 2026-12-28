package reality

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/sha512"
	gotls "crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/cloudflare/circl/sign/mldsa/mldsa65"
	utls "github.com/refraction-networking/utls"
	"github.com/xtls/reality"
	"github.com/xtls/xray-core/common/crypto"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/utils"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/transport/internet/tls"
	"golang.org/x/net/http2"
)

type Conn struct {
	*reality.Conn
	suppressCloseNotify atomic.Bool
}

func (c *Conn) SuppressCloseNotify() {
	c.suppressCloseNotify.Store(true)
}

func (c *Conn) Close() error {
	if c.suppressCloseNotify.Load() {
		return c.Conn.NetConn().Close()
	}
	return c.Conn.Close()
}

func (c *Conn) HandshakeAddress() net.Address {
	if err := c.Handshake(); err != nil {
		return nil
	}
	state := c.ConnectionState()
	if state.ServerName == "" {
		return nil
	}
	return net.ParseAddress(state.ServerName)
}

func Server(c net.Conn, config *reality.Config) (net.Conn, error) {
	return ServerContext(context.Background(), c, config)
}

func ensurePostHandshakeRecordsDetected(config *reality.Config) {
	if config == nil || len(config.ServerNames) == 0 {
		return
	}
	if config.Dest == "" {
		for sni := range config.ServerNames {
			for _, alpn := range [...]string{" 0", " 1", " 2"} {
				reality.GlobalPostHandshakeRecordsLens.LoadOrStore(config.Dest+" "+sni+alpn, []int{})
			}
		}
		return
	}
	missing := false
	for sni := range config.ServerNames {
		for _, alpn := range [...]string{" 0", " 1", " 2"} {
			if _, ok := reality.GlobalPostHandshakeRecordsLens.Load(config.Dest + " " + sni + alpn); !ok {
				missing = true
				break
			}
		}
		if missing {
			break
		}
	}
	if missing {
		reality.DetectPostHandshakeRecordsLens(config)
	}
}

// ServerContext keeps shutdown ownership only until REALITY authentication or fallback completes.
func ServerContext(ctx context.Context, c net.Conn, config *reality.Config) (net.Conn, error) {
	ensurePostHandshakeRecordsDetected(config)
	realityConn, err := reality.Server(ctx, c, config)
	if err != nil {
		return nil, err
	}
	return &Conn{Conn: realityConn}, nil
}

type UConn struct {
	*utls.UConn
	Config     *Config
	ServerName string
	AuthKey    []byte
	Verified   bool
}

func (c *UConn) SuppressCloseNotify() {
	// Chrome uTLS always closes the underlying transport directly without sending close_notify.
}

func (c *UConn) Close() error {
	return c.NetConn().Close()
}

func (c *UConn) HandshakeAddress() net.Address {
	if err := c.Handshake(); err != nil {
		return nil
	}
	state := c.ConnectionState()
	if state.ServerName == "" {
		return nil
	}
	return net.ParseAddress(state.ServerName)
}

func (c *UConn) VerifyPeerCertificate(rawCerts [][]byte, verifiedChains [][]*x509.Certificate) error {
	if len(rawCerts) == 0 {
		return errors.New("REALITY: 对端没有提供证书")
	}
	if c.Config.Show {
		localAddr := c.LocalAddr().String()
		fmt.Printf("REALITY localAddr: %v\tis using X25519MLKEM768 for TLS' communication: %v\n", localAddr, c.HandshakeState.ServerHello.ServerShare.Group == utls.X25519MLKEM768)
		fmt.Printf("REALITY localAddr: %v\tis using ML-DSA-65 for cert's extra verification: %v\n", localAddr, len(c.Config.Mldsa65Verify) > 0)
	}
	p, ok := reflect.TypeOf(c.Conn).Elem().FieldByName("peerCertificates")
	if !ok || p.Type != reflect.TypeFor[[]*x509.Certificate]() {
		return errors.New("REALITY: 无法读取对端证书")
	}
	certs := *(*([]*x509.Certificate))(unsafe.Pointer(uintptr(unsafe.Pointer(c.Conn)) + p.Offset))
	if len(certs) == 0 || certs[0] == nil {
		return errors.New("REALITY: 对端没有提供证书")
	}
	if pub, ok := certs[0].PublicKey.(ed25519.PublicKey); ok {
		h := hmac.New(sha512.New, c.AuthKey)
		h.Write(pub)
		if bytes.Equal(h.Sum(nil), certs[0].Signature) {
			if len(c.Config.Mldsa65Verify) > 0 {
				if len(certs[0].Extensions) > 0 {
					h.Write(c.HandshakeState.Hello.Raw)
					h.Write(c.HandshakeState.ServerHello.Raw)
					verify, err := mldsa65.Scheme().UnmarshalBinaryPublicKey(c.Config.Mldsa65Verify)
					if err != nil {
						return err
					}
					if mldsa65.Verify(verify.(*mldsa65.PublicKey), h.Sum(nil), nil, certs[0].Extensions[0].Value) {
						c.Verified = true
						return nil
					}
				}
			} else {
				c.Verified = true
				return nil
			}
		}
	}
	opts := x509.VerifyOptions{
		DNSName:       c.ServerName,
		Intermediates: x509.NewCertPool(),
	}
	for _, cert := range certs[1:] {
		opts.Intermediates.AddCert(cert)
	}
	if _, err := certs[0].Verify(opts); err != nil {
		return err
	}
	return nil
}

// REALITY replaces the legacy session ID in the serialized uTLS ClientHello.
// Check its fixed layout before writing any part of the handshake.
func clientHelloSessionID(hello *utls.PubClientHelloMsg) ([]byte, error) {
	const (
		randomStart = 4 + 2 // handshake header and legacy version
		randomEnd   = randomStart + 32
		idStart     = randomEnd + 1 // one-byte session ID length
		idSize      = 32
	)
	if hello == nil || len(hello.Raw) < idStart+idSize {
		return nil, errors.New("REALITY: incomplete ClientHello")
	}
	raw := hello.Raw
	bodyLen := int(raw[1])<<16 | int(raw[2])<<8 | int(raw[3])
	if raw[0] != 1 || bodyLen != len(raw)-4 || raw[randomEnd] != idSize ||
		!bytes.Equal(hello.Random, raw[randomStart:randomEnd]) {
		return nil, errors.New("REALITY: incompatible ClientHello layout")
	}
	return raw[idStart : idStart+idSize], nil
}

// UClient owns c until it hands it to the caller or the certificate fallback.
func UClient(c net.Conn, config *Config, ctx context.Context, dest net.Destination) (net.Conn, error) {
	// A completed handshake hands the socket to the caller or the spider.
	handshakeComplete := false
	defer func() {
		if !handshakeComplete {
			_ = c.Close()
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	localAddr := c.LocalAddr().String()
	uConn := &UConn{
		Config: config,
	}
	utlsConfig := &utls.Config{
		DynamicRecordSizingDisabled: true,
		VerifyPeerCertificate:       uConn.VerifyPeerCertificate,
		ServerName:                  config.ServerName,
		InsecureSkipVerify:          true,
		SessionTicketsDisabled:      true,
		KeyLogWriter:                KeyLogWriterFromConfig(config),
	}
	if closer, ok := utlsConfig.KeyLogWriter.(io.Closer); ok {
		defer closer.Close()
	}
	if utlsConfig.ServerName == "" {
		utlsConfig.ServerName = dest.Address.String()
	}
	uConn.ServerName = utlsConfig.ServerName
	fingerprint := tls.GetFingerprint(config.Fingerprint)
	if fingerprint == nil {
		return nil, errors.New("REALITY: failed to get fingerprint")
	}
	uConn.UConn = utls.UClient(c, utlsConfig, *fingerprint)
	{
		if err := uConn.BuildHandshakeState(); err != nil {
			return nil, err
		}
		hello := uConn.HandshakeState.Hello
		sessionID, err := clientHelloSessionID(hello)
		if err != nil {
			return nil, err
		}
		hello.SessionId = make([]byte, len(sessionID))
		clear(sessionID)
		hello.SessionId[0] = core.Version_x
		hello.SessionId[1] = core.Version_y
		hello.SessionId[2] = core.Version_z
		hello.SessionId[3] = 0 // reserved
		binary.BigEndian.PutUint32(hello.SessionId[4:], uint32(time.Now().Unix()))
		copy(hello.SessionId[8:], config.ShortId)
		if config.Show {
			fmt.Printf("REALITY localAddr: %v\thello.SessionId[:16]: %v\n", localAddr, hello.SessionId[:16])
		}
		publicKey, err := ecdh.X25519().NewPublicKey(config.PublicKey)
		if err != nil {
			return nil, errors.New("REALITY: nil publicKey").Base(err)
		}
		var ecdhe *ecdh.PrivateKey
		if keys := uConn.HandshakeState.State13.KeyShareKeys; keys != nil {
			ecdhe = keys.Ecdhe
			if ecdhe == nil {
				ecdhe = keys.MlkemEcdhe
			}
		}
		if ecdhe == nil {
			return nil, errors.New("Current fingerprint ", uConn.ClientHelloID.Client, uConn.ClientHelloID.Version, " does not support TLS 1.3, REALITY handshake cannot establish.")
		}
		if uConn.AuthKey, err = ecdhe.ECDH(publicKey); err != nil {
			return nil, errors.New("REALITY: nil sharedKey").Base(err)
		}
		if uConn.AuthKey, err = hkdf.Key(sha256.New, uConn.AuthKey, hello.Random[:20], "REALITY", 32); err != nil {
			return nil, errors.New("REALITY: nil authKey").Base(err)
		}
		aead := crypto.NewAesGcm(uConn.AuthKey)
		if config.Show {
			fmt.Printf("REALITY localAddr: %v\tuConn.AuthKey[:16]: %v\tAEAD: %T\n", localAddr, uConn.AuthKey[:16], aead)
		}
		aead.Seal(hello.SessionId[:0], hello.Random[20:], hello.SessionId[:16], hello.Raw)
		copy(sessionID, hello.SessionId)
	}
	handshake := tls.UConn{UConn: uConn.UConn}
	if err := handshake.HandshakeContext(ctx); err != nil {
		return nil, err
	}
	if config.Show {
		fmt.Printf("REALITY localAddr: %v\tuConn.Verified: %v\n", localAddr, uConn.Verified)
	}
	if !uConn.Verified {
		errors.LogError(ctx, "REALITY: received real certificate (potential MITM or redirection)")
		if len(config.SpiderY) < 10 {
			return nil, errors.New("REALITY: processed invalid connection")
		}
		client := &http.Client{
			Transport: &http2.Transport{
				DialTLSContext: func(ctx context.Context, network, addr string, cfg *gotls.Config) (net.Conn, error) {
					if config.Show {
						fmt.Printf("REALITY localAddr: %v\tDialTLSContext\n", localAddr)
					}
					return uConn, nil
				},
			},
		}
		handshakeComplete = true
		if err := uConn.startSpider(ctx, client); err != nil {
			return nil, err
		}
		return nil, errors.New("REALITY: processed invalid connection")
	}
	handshakeComplete = true
	return uConn, nil
}

func waitSpider(ctx context.Context, from, to int64) error {
	delay := time.Duration(crypto.RandBetween(from, to)) * time.Millisecond
	if delay <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (uConn *UConn) startSpider(ctx context.Context, client *http.Client) error {
	// Dial cancellation owns fallback only through the configured return delay.
	workerCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	abort := sync.OnceFunc(func() {
		cancel()
		// Interrupt blocked writes as well as requests waiting on context.
		_ = uConn.NetConn().Close()
	})
	go func() {
		defer cancel()
		uConn.spider(workerCtx, client, abort)
	}()
	if err := waitSpider(ctx, uConn.Config.SpiderY[8], uConn.Config.SpiderY[9]); err != nil {
		abort()
		return err
	}
	return nil
}

func (uConn *UConn) spider(ctx context.Context, client *http.Client, abort func()) {
	config := uConn.Config
	localAddr := uConn.LocalAddr().String()
	prefix := []byte("https://" + uConn.ServerName)
	maps.Lock()
	if maps.maps == nil {
		maps.maps = make(map[string]map[string]struct{})
	}
	paths := maps.maps[uConn.ServerName]
	if paths == nil {
		paths = make(map[string]struct{})
		paths[config.SpiderX] = struct{}{}
		maps.maps[uConn.ServerName] = paths
	}
	firstURL := string(prefix) + getPathLocked(paths)
	maps.Unlock()
	get := func(first bool) error {
		url := firstURL
		if !first {
			maps.Lock()
			url = string(prefix) + getPathLocked(paths)
			maps.Unlock()
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return err
		}
		utils.TryDefaultHeadersWith(req.Header, "nav")
		if first && config.Show {
			fmt.Printf("REALITY localAddr: %v\treq.UserAgent(): %v\n", localAddr, req.UserAgent())
		}
		times := 1
		if !first {
			times = int(crypto.RandBetween(config.SpiderY[4], config.SpiderY[5]))
		}
		for j := 0; j < times; j++ {
			if !first && j == 0 {
				req.Header.Set("Referer", firstURL)
			}
			req.AddCookie(&http.Cookie{Name: "padding", Value: strings.Repeat("0", int(crypto.RandBetween(config.SpiderY[0], config.SpiderY[1])))})
			resp, err := client.Do(req)
			if err != nil {
				return err
			}
			body, readErr := io.ReadAll(resp.Body)
			closeErr := resp.Body.Close()
			if readErr != nil {
				return readErr
			}
			if closeErr != nil {
				return closeErr
			}
			req.Header.Set("Referer", req.URL.String())
			maps.Lock()
			for _, m := range href.FindAllSubmatch(body, -1) {
				m[1] = bytes.TrimPrefix(m[1], prefix)
				if !bytes.Contains(m[1], dot) {
					paths[string(m[1])] = struct{}{}
				}
			}
			req.URL.Path = getPathLocked(paths)
			if config.Show {
				fmt.Printf("REALITY localAddr: %v\treq.Referer(): %v\n", localAddr, req.Referer())
				fmt.Printf("REALITY localAddr: %v\tlen(body): %v\n", localAddr, len(body))
				fmt.Printf("REALITY localAddr: %v\tlen(paths): %v\n", localAddr, len(paths))
			}
			maps.Unlock()
			if !first {
				if err := waitSpider(ctx, config.SpiderY[6], config.SpiderY[7]); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := get(true); err != nil {
		abort()
		return
	}
	concurrency := int(crypto.RandBetween(config.SpiderY[2], config.SpiderY[3]))
	var workers sync.WaitGroup
	for i := 0; i < concurrency && ctx.Err() == nil; i++ {
		workers.Go(func() {
			if err := get(false); err != nil {
				abort()
			}
		})
	}
	workers.Wait()
	// Successful fallback still leaves the connection open for the peer.
}

var (
	href = regexp.MustCompile(`href="([/h].*?)"`)
	dot  = []byte(".")
)

var maps struct {
	sync.Mutex
	maps map[string]map[string]struct{}
}

func getPathLocked(paths map[string]struct{}) string {
	stopAt := int(crypto.RandBetween(0, int64(len(paths)-1)))
	i := 0
	for s := range paths {
		if i == stopAt {
			return s
		}
		i++
	}
	return "/"
}
