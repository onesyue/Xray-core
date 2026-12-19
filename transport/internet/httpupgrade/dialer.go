package httpupgrade

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/base64"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/utils"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
	"github.com/xtls/xray-core/transport/internet/tls"
)

type ConnRF struct {
	net.Conn
	Req   *http.Request
	First bool
	readState
	failed error
}

var errUnrecognizedReply = errors.New("unrecognized reply")

func (c *ConnRF) receive(closeConn func()) error {
	c.First = false
	c.buffered = bufio.NewReader(c.Conn)
	resp, err := http.ReadResponse(c.buffered, c.Req)
	if err != nil {
		closeConn()
		return err
	}
	defer resp.Body.Close()
	if resp.Status != "101 Switching Protocols" ||
		strings.ToLower(resp.Header.Get("Upgrade")) != "websocket" ||
		strings.ToLower(resp.Header.Get("Connection")) != "upgrade" {
		// Close before Body.Close can attempt to drain an untrusted reply.
		closeConn()
		return errUnrecognizedReply
	}
	return nil
}

func recordHandshake(err error) {
	if err == errUnrecognizedReply {
		counters.Rejected()
	} else {
		counters.HandshakeError(err)
	}
}

func (c *ConnRF) Read(b []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.First {
		c.failed = c.receive(func() { c.Conn.Close() })
		recordHandshake(c.failed)
	}
	if c.failed != nil {
		return 0, c.failed
	}
	return c.read(c.Conn, b)
}

func (c *ConnRF) Close() error {
	c.stream.Close(&counters)
	return c.Conn.Close()
}

func dialhttpUpgrade(ctx context.Context, dest net.Destination, streamSettings *internet.MemoryStreamConfig) (net.Conn, error) {
	var pconn net.Conn
	var err error
	if streamSettings.FinalMask != nil {
		pconn, err = streamSettings.FinalMask.DialTCP(ctx, dest)
	} else {
		pconn, err = internet.DialSystem(ctx, dest, streamSettings.SocketSettings)
	}
	if err != nil {
		errors.LogErrorInner(ctx, err, "failed to dial to ", dest)
		return nil, err
	}

	return handshake(ctx, pconn, dest, streamSettings)
}

func handshake(ctx context.Context, pconn net.Conn, dest net.Destination, streamSettings *internet.MemoryStreamConfig) (result net.Conn, err error) {
	// Dial cancellation owns the socket only until the connection is handed off.
	closeRaw := sync.OnceFunc(func() { pconn.Close() })
	stop := context.AfterFunc(ctx, closeRaw)
	defer func() {
		if !stop() || ctx.Err() != nil {
			result, err = nil, ctx.Err()
		}
		if err != nil {
			closeRaw()
			recordHandshake(err)
		}
	}()
	transportConfiguration := streamSettings.ProtocolSettings.(*Config)
	var conn net.Conn
	var requestURL url.URL
	tConfig := tls.ConfigFromStreamSettings(streamSettings)
	if tConfig != nil {
		tlsConfig := tConfig.GetTLSConfig(tls.WithDestination(dest), tls.WithNextProto("http/1.1"))
		if fingerprint := tls.GetFingerprint(tConfig.Fingerprint); fingerprint != nil {
			conn = tls.UClient(pconn, tlsConfig, fingerprint)
			if err := conn.(*tls.UConn).WebsocketHandshakeContext(ctx); err != nil {
				return nil, err
			}
		} else {
			counters.Fallback()
			conn = tls.Client(pconn, tlsConfig)
		}
		requestURL.Scheme = "https"
	} else {
		conn = pconn
		requestURL.Scheme = "http"
	}

	requestURL.Host = transportConfiguration.Host
	if requestURL.Host == "" && tConfig != nil {
		requestURL.Host = tConfig.ServerName
	}
	if requestURL.Host == "" {
		requestURL.Host = dest.Address.String()
	}
	requestURL.Path = transportConfiguration.GetNormalizedPath()
	req := &http.Request{
		Method: http.MethodGet,
		URL:    &requestURL,
		Header: make(http.Header),
	}
	for key, value := range transportConfiguration.Header {
		AddHeader(req.Header, key, value)
	}
	utils.TryDefaultHeadersWith(req.Header, "ws")
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")

	// make a valid Sec-WebSocket-Key if not present
	if len(req.Header.Values("Sec-WebSocket-Key")) == 0 {
		var buf [16]byte
		rand.Read(buf[:])
		req.Header.Set("Sec-WebSocket-Key", base64.StdEncoding.EncodeToString(buf[:]))
	}
	if len(req.Header.Values("Sec-WebSocket-Version")) == 0 {
		req.Header.Set("Sec-WebSocket-Version", "13")
	}

	err = req.Write(conn)
	if err != nil {
		return nil, err
	}

	connRF := &ConnRF{
		Conn:  conn,
		Req:   req,
		First: true,
	}

	if transportConfiguration.Ed == 0 {
		err = connRF.receive(closeRaw)
		if err != nil {
			return nil, err
		}
	}

	return connRF, nil
}

// http.Header.Add() will convert headers to MIME header format.
// Some people don't like this because they want to send "Web*S*ocket".
// So we add a simple function to replace that method.
func AddHeader(header http.Header, key, value string) {
	header[key] = append(header[key], value)
}

func Dial(ctx context.Context, dest net.Destination, streamSettings *internet.MemoryStreamConfig) (stat.Connection, error) {
	errors.LogInfo(ctx, "creating connection to ", dest)

	conn, err := dialhttpUpgrade(ctx, dest, streamSettings)
	if err != nil {
		return nil, errors.New("failed to dial request to ", dest).Base(err)
	}
	return stat.Connection(conn), nil
}

func init() {
	common.Must(internet.RegisterTransportDialer(protocolName, Dial))
}
