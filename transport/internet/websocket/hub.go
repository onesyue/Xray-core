package websocket

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	http_proto "github.com/xtls/xray-core/common/protocol/http"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/tcp/diagnostics"
	v2tls "github.com/xtls/xray-core/transport/internet/tls"
	"google.golang.org/protobuf/proto"
)

type requestHandler struct {
	host           string
	path           string
	ln             *Listener
	socketSettings *internet.SocketConfig
}

var replacer = strings.NewReplacer("+", "-", "/", "_")

// Accept both base64 alphabets, with or without trailing padding. Never
// remove embedded padding or deliver a partial decode as stream data.
func decodeEarlyData(value string) []byte {
	encoding := base64.RawURLEncoding
	if strings.HasSuffix(value, "=") {
		encoding = base64.URLEncoding
	}
	ed, err := encoding.DecodeString(replacer.Replace(value))
	if err != nil {
		return nil
	}
	return ed
}

var upgrader = &websocket.Upgrader{
	ReadBufferSize:   0,
	WriteBufferSize:  0,
	HandshakeTimeout: time.Second * 4,
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

func (h *requestHandler) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if len(h.host) > 0 && !internet.IsValidHTTPHost(request.Host, h.host) {
		errors.LogInfo(context.Background(), "failed to validate host, request:", request.Host, ", config:", h.host)
		writer.WriteHeader(http.StatusNotFound)
		return
	}
	if request.URL.Path != h.path {
		errors.LogInfo(context.Background(), "failed to validate path, request:", request.URL.Path, ", config:", h.path)
		writer.WriteHeader(http.StatusNotFound)
		return
	}

	var extraReader io.Reader
	responseHeader := http.Header{}
	if str := request.Header.Get("Sec-WebSocket-Protocol"); str != "" {
		if ed := decodeEarlyData(str); len(ed) > 0 {
			extraReader = bytes.NewReader(ed)
			responseHeader.Set("Sec-WebSocket-Protocol", str)
		}
	}

	conn, err := upgrader.Upgrade(writer, request, responseHeader)
	if err != nil {
		h.ln.counters.Accept(err)
		errors.LogInfoInner(context.Background(), err, "failed to convert to WebSocket connection")
		return
	}

	remoteAddr := conn.RemoteAddr()
	var trustedXFF []string
	if h.socketSettings != nil {
		trustedXFF = h.socketSettings.TrustedXForwardedFor
	}
	remoteAddr = http_proto.ApplyTrustedXForwardedFor(request.Header, trustedXFF, remoteAddr)

	h.ln.counters.Accept(nil)
	h.ln.addConn(newConnection(conn, remoteAddr, extraReader, h.ln.config.HeartbeatPeriod, h.ln.counters))
}

type Listener struct {
	sync.Mutex
	counters  *diagnostics.Counters
	closeOnce sync.Once
	closeErr  error
	server    http.Server
	listener  net.Listener
	config    *Config
	addConn   internet.ConnHandler
}

// Serve closes its listener on return. Share the external Close guard.
type serverListener struct{ *Listener }

func (l serverListener) Accept() (net.Conn, error) { return l.listener.Accept() }

func ListenWS(ctx context.Context, address net.Address, port net.Port, streamSettings *internet.MemoryStreamConfig, addConn internet.ConnHandler) (internet.Listener, error) {
	l := &Listener{
		addConn:  addConn,
		counters: diagnostics.WebSocket(ctx),
	}
	wsSettings := streamSettings.ProtocolSettings.(*Config)
	l.config = wsSettings
	socketSettings := streamSettings.SocketSettings
	if l.config != nil {
		if socketSettings == nil {
			socketSettings = &internet.SocketConfig{}
		}
		if l.config.AcceptProxyProtocol && !socketSettings.AcceptProxyProtocol {
			socketSettings = proto.Clone(socketSettings).(*internet.SocketConfig)
			socketSettings.AcceptProxyProtocol = true
		}
	}
	var listener net.Listener
	var err error
	var addr net.Addr
	if port == net.Port(0) { // unix
		addr = &net.UnixAddr{Name: address.Domain(), Net: "unix"}
	} else { // tcp
		addr = &net.TCPAddr{IP: address.IP(), Port: int(port)}
	}
	if streamSettings.FinalMask != nil {
		listener, err = streamSettings.FinalMask.Listen(ctx, addr)
	} else {
		listener, err = internet.ListenSystem(ctx, addr, socketSettings)
	}
	if err != nil {
		return nil, errors.New("failed to listen ", addr.Network(), "(for WS) on ", address, ":", port).Base(err)
	}
	errors.LogInfo(ctx, "listening ", addr.Network(), "(for WS) on ", address, ":", port)

	if socketSettings != nil && socketSettings.AcceptProxyProtocol {
		errors.LogWarning(ctx, "accepting PROXY protocol")
	}

	if config := v2tls.ConfigFromStreamSettings(streamSettings); config != nil {
		if tlsConfig := config.GetTLSConfig(); tlsConfig != nil {
			listener = tls.NewListener(listener, tlsConfig)
		}
	}

	l.listener = listener

	l.server = http.Server{
		Handler: &requestHandler{
			host:           wsSettings.Host,
			path:           wsSettings.GetNormalizedPath(),
			ln:             l,
			socketSettings: socketSettings,
		},
		ReadHeaderTimeout: time.Second * 4,
		MaxHeaderBytes:    8192,
	}

	go func() {
		if err := l.server.Serve(serverListener{l}); err != nil {
			errors.LogWarningInner(ctx, err, "failed to serve http for WebSocket")
		}
	}()

	return l, err
}

// Addr implements net.Listener.Addr().
func (ln *Listener) Addr() net.Addr {
	return ln.listener.Addr()
}

// Close implements net.Listener.Close().
func (ln *Listener) Close() error {
	ln.closeOnce.Do(func() {
		ln.closeErr = ln.listener.Close()
		ln.counters.Close(ln.closeErr)
	})
	return ln.closeErr
}

func init() {
	common.Must(internet.RegisterTransportListener(protocolName, ListenWS))
}
