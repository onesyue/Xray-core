package splithttp

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"sync"
	"sync/atomic"

	"github.com/apernet/quic-go/http3"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/signal/done"
)

// interface to abstract between use of browser dialer, vs net/http
type DialerClient interface {
	IsClosed() bool

	// ctx, url, sessionId, body, uploadOnly
	OpenStream(context.Context, string, string, io.Reader, bool) (io.ReadCloser, net.Addr, net.Addr, error)

	// ctx, url, sessionId, seqStr, body, contentLength
	PostPacket(context.Context, string, string, string, buf.MultiBuffer) error
}

// implements splithttp.DialerClient in terms of direct network connections
type DefaultDialerClient struct {
	transportConfig *Config
	client          *http.Client
	closed          atomic.Bool
	httpVersion     string
	// pool of net.Conn, created using dialUploadConn
	uploadRawPool  *sync.Pool
	dialUploadConn func(ctxInner context.Context) (net.Conn, error)
}

func (c *DefaultDialerClient) IsClosed() bool {
	return c.closed.Load()
}

func (c *DefaultDialerClient) OpenStream(ctx context.Context, url string, sessionId string, body io.Reader, uploadOnly bool) (io.ReadCloser, net.Addr, net.Addr, error) {
	if err := ctx.Err(); err != nil {
		counters.HandshakeError(err)
		return nil, nil, nil, err
	}
	// The dial context owns setup only. The returned reader owns the
	// request once a transport connection has been obtained.
	streamCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	wrc := &WaitReadCloser{wait: done.New(), cancel: cancel}
	type result struct {
		conn net.Conn
		err  error
	}
	var first result
	ready := make(chan struct{})
	var once sync.Once
	publish := func(r result) {
		once.Do(func() {
			if err := ctx.Err(); err != nil {
				wrc.Close()
				counters.HandshakeError(err)
				first.err = err
			} else {
				first = r
				if r.err != nil {
					counters.HandshakeError(r.err)
					if !uploadOnly {
						c.closed.Store(true)
					}
				}
			}
			close(ready)
		})
	}
	streamCtx = httptrace.WithClientTrace(streamCtx, &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			publish(result{conn: info.Conn})
		},
	})
	method := "GET"
	if body != nil {
		method = c.transportConfig.GetNormalizedUplinkHTTPMethod()
	}
	req, err := http.NewRequestWithContext(streamCtx, method, url, body)
	if err != nil {
		cancel()
		counters.HandshakeError(err)
		return nil, nil, nil, err
	}
	c.transportConfig.FillStreamRequest(req, sessionId, "")

	go func() {
		resp, err := c.client.Do(req)
		// Some transports do not implement GotConn. Retries can fire it
		// multiple times. Publish at most one immutable result.
		publish(result{err: err})
		if err != nil {
			if first.err == nil && streamCtx.Err() == nil {
				counters.HandshakeError(err)
				if !uploadOnly {
					c.closed.Store(true)
					errors.LogInfoInner(ctx, err, "failed to "+method+" "+url)
				}
			}
			common.Close(body)
			wrc.Close()
			return
		}
		if resp.StatusCode != http.StatusOK && streamCtx.Err() == nil {
			counters.Rejected()
			if !uploadOnly {
				errors.LogInfo(ctx, "unexpected status ", resp.StatusCode)
			}
		}
		if resp.StatusCode != http.StatusOK || uploadOnly {
			if resp.StatusCode == http.StatusOK && streamCtx.Err() == nil {
				// Draining a successful upload keeps its request body alive.
				io.Copy(io.Discard, resp.Body)
			}
			resp.Body.Close()
			common.Close(body)
			wrc.Close()
			return
		}
		wrc.Set(resp.Body)
	}()

	select {
	case <-ready:
	case <-ctx.Done():
		publish(result{})
	}
	if first.err != nil {
		return nil, nil, nil, first.err
	}
	if first.conn == nil {
		return wrc, nil, nil, nil
	}
	return wrc, first.conn.RemoteAddr(), first.conn.LocalAddr(), nil
}

func (c *DefaultDialerClient) PostPacket(ctx context.Context, url string, sessionId string, seqStr string, payload buf.MultiBuffer) error {
	method := c.transportConfig.GetNormalizedUplinkHTTPMethod()
	req, err := http.NewRequestWithContext(context.WithoutCancel(ctx), method, url, nil)
	if err != nil {
		return err
	}
	c.transportConfig.FillPacketRequest(req, sessionId, seqStr, payload)

	if c.httpVersion != "1.1" {
		resp, err := c.client.Do(req)
		if err != nil {
			c.closed.Store(true)
			return err
		}

		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			counters.Rejected()
			return errors.New("bad status code:", resp.Status)
		}
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			counters.FramingError()
			return err
		}
	} else {
		// stringify the entire HTTP/1.1 request so it can be
		// safely retried. if instead req.Write is called multiple
		// times, the body is already drained after the first
		// request
		requestBuff := new(bytes.Buffer)
		requestBuff.Grow(512 + int(req.ContentLength))
		if err := req.Write(requestBuff); err != nil {
			return err
		}

		var uploadConn any
		var h1UploadConn *H1Conn

		for {
			uploadConn = c.uploadRawPool.Get()
			newConnection := uploadConn == nil
			if newConnection {
				newConn, err := c.dialUploadConn(context.WithoutCancel(ctx))
				if err != nil {
					return err
				}
				h1UploadConn = NewH1Conn(newConn)
				uploadConn = h1UploadConn
			} else {
				h1UploadConn = uploadConn.(*H1Conn)

				if h1UploadConn.UnreadedResponsesCount > 0 {
					reuse, err := h1UploadConn.readResponse(req)
					if err != nil {
						c.closed.Store(true)
						return err
					}
					if !reuse {
						h1UploadConn.Close()
						counters.Fallback()
						continue
					}
				}
			}

			_, err := h1UploadConn.Write(requestBuff.Bytes())
			// if the write failed, we try another connection from
			// the pool, until the write on a new connection fails.
			// failed writes to a pooled connection are normal when
			// the connection has been closed in the meantime.
			if err == nil {
				break
			}
			h1UploadConn.Close()
			if newConnection {
				return err
			}
			counters.Fallback()
		}

		c.uploadRawPool.Put(uploadConn)
	}

	return nil
}

// Consume an explicitly tracked response before reuse. Normal pipelined
// uploads must not wait for the previous response before writing.
func (c *H1Conn) readResponse(req *http.Request) (bool, error) {
	resp, err := http.ReadResponse(c.RespBufReader, req)
	if err != nil {
		c.Close()
		counters.FramingError()
		return false, fmt.Errorf("error while reading response: %w", err)
	}
	c.UnreadedResponsesCount--
	if resp.StatusCode != http.StatusOK {
		counters.Rejected()
		c.Close() // Do not let Body.Close block draining a failed response.
		resp.Body.Close()
		return false, fmt.Errorf("got non-200 error response code: %d", resp.StatusCode)
	}
	_, err = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if err != nil {
		c.Close()
		counters.FramingError()
		return false, err
	}
	return !resp.Close, nil
}

// HTTP/1.1 and HTTP/2 will close itself, we only handle HTTP/3 here
func (c *DefaultDialerClient) Close() error {
	transport := c.client.Transport
	if h3Transport, ok := transport.(*http3.Transport); ok {
		h3Transport.Close()
	}
	return nil
}

type WaitReadCloser struct {
	cancel context.CancelFunc
	wait   *done.Instance
	reader atomic.Pointer[io.ReadCloser]
}

func (w *WaitReadCloser) Set(rc io.ReadCloser) {
	w.reader.Store(&rc)
	if w.wait.Done() {
		if p := w.reader.Swap(nil); p != nil {
			(*p).Close()
		}
	}
	w.wait.Close()
}

func (w *WaitReadCloser) Read(b []byte) (int, error) {
	rc := w.reader.Load()
	if rc == nil {
		<-w.wait.Wait()
		if rc = w.reader.Load(); rc == nil {
			return 0, io.ErrClosedPipe
		}
	}
	return (*rc).Read(b)
}

func (w *WaitReadCloser) Close() error {
	if w.cancel != nil {
		w.cancel()
	}
	w.wait.Close()
	if p := w.reader.Swap(nil); p != nil {
		return (*p).Close()
	}
	return nil
}
