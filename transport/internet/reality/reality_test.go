package reality

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	utls "github.com/refraction-networking/utls"
	goreality "github.com/xtls/reality"
	xnet "github.com/xtls/xray-core/common/net"
)

func testPipe(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	raw, peer := net.Pipe()
	t.Cleanup(func() {
		raw.Close()
		peer.Close()
	})
	return raw, peer
}

func requireClosed(t *testing.T, peer net.Conn) {
	t.Helper()
	if err := peer.SetDeadline(time.Time{}); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal("握手失败后原始连接仍然打开")
	}
}

func TestServerContextDialFailure(t *testing.T) {
	raw, peer := testPipe(t)
	cfg := &goreality.Config{
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			return nil, os.ErrDeadlineExceeded
		},
	}
	conn, err := ServerContext(t.Context(), raw, cfg)
	requireClosed(t, peer)
	if conn != nil || err == nil {
		t.Fatal("拨号失败时不应返回连接")
	}
}

func TestClientSessionIDBounds(t *testing.T) {
	raw := make([]byte, 72)
	raw[38] = 32
	hello := &utls.PubClientHelloMsg{Random: make([]byte, 32)}
	for n := 0; n < 71; n++ {
		hello.Raw = raw[:n]
		if clientSessionID(hello) != nil {
			t.Fatalf("接受了截断的握手消息，长度 %d", n)
		}
	}
	for _, n := range []int{71, 72} {
		hello.Raw = raw[:n]
		if id := clientSessionID(hello); len(id) != 32 || &id[0] != &raw[39] {
			t.Fatal("会话标识位置或长度错误")
		}
	}
	raw[38] = 31
	if clientSessionID(hello) != nil {
		t.Fatal("接受了错误的会话标识长度")
	}
	raw[38] = 32
	hello.Random = hello.Random[:31]
	if clientSessionID(hello) != nil || clientSessionID(nil) != nil {
		t.Fatal("接受了不完整的握手状态")
	}
}

func TestUClientSetupFailure(t *testing.T) {
	for _, tc := range []struct {
		name        string
		fingerprint string
		key         []byte
		want        error
	}{
		{"unknown", "test-unknown", nil, nil},
		{"shortKey", "chrome", []byte{1}, nil},
		{"unsupported", "hellochrome_58", make([]byte, 32), nil},
		{"deadline", "chrome", append([]byte{9}, make([]byte, 31)...), os.ErrDeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, peer := testPipe(t)
			if err := raw.SetWriteDeadline(time.Unix(1, 0)); err != nil {
				t.Fatal("设置写入截止时间失败")
			}
			dest := xnet.TCPDestination(xnet.DomainAddress("test.invalid"), 443)
			cfg := &Config{Fingerprint: tc.fingerprint, PublicKey: tc.key}
			conn, err := UClient(raw, cfg, t.Context(), dest)
			if conn != nil || err == nil || (tc.want != nil && !errors.Is(err, tc.want)) {
				t.Fatalf("握手失败结果不符，错误类型 %T", err)
			}
			requireClosed(t, peer)
		})
	}
}

func TestUClientContextDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw, peer := testPipe(t)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		dest := xnet.TCPDestination(xnet.DomainAddress("test.invalid"), 443)
		cfg := &Config{Fingerprint: "chrome", PublicKey: append([]byte{9}, make([]byte, 31)...)}
		conn, err := UClient(raw, cfg, ctx, dest)
		if conn != nil || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("握手未按上下文超时，错误类型 %T", err)
		}
		requireClosed(t, peer)
	})
}

type spiderTransport func(*http.Request) (*http.Response, error)

func (f spiderTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

type spiderBody struct {
	err    error
	closed *atomic.Int32
}

func (b *spiderBody) Read([]byte) (int, error) { return 0, b.err }
func (b *spiderBody) Close() error {
	b.closed.Add(1)
	return nil
}

func testSpider(t *testing.T) (*UConn, net.Conn) {
	t.Helper()
	raw, peer := testPipe(t)
	return &UConn{
		UConn:      utls.UClient(raw, &utls.Config{}, utls.HelloChrome_Auto),
		ServerName: "spider.invalid",
		Config:     &Config{SpiderX: "/", SpiderY: []int64{0, 0, 2, 2, 2, 2, 0, 0, 0, 0}},
	}, peer
}

func TestSpiderResponses(t *testing.T) {
	for _, tc := range []struct {
		name   string
		failAt int32
		want   int32
	}{
		{"success", 0, 5},
		{"initialReadError", 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				conn, peer := testSpider(t)
				var requests, closed atomic.Int32
				client := &http.Client{Transport: spiderTransport(func(r *http.Request) (*http.Response, error) {
					body := &spiderBody{err: io.EOF, closed: &closed}
					if requests.Add(1) == tc.failAt {
						body.err = io.ErrUnexpectedEOF
					}
					return &http.Response{StatusCode: http.StatusOK, Body: body}, nil
				})}
				if err := conn.startSpider(t.Context(), client); err != nil {
					t.Fatal("回退启动失败")
				}
				synctest.Wait()
				if requests.Load() != tc.want || closed.Load() != tc.want {
					t.Fatalf("请求数 %d，已关闭的响应数 %d，预期均为 %d", requests.Load(), closed.Load(), tc.want)
				}
				if tc.failAt != 0 {
					requireClosed(t, peer)
				} else if peer.SetDeadline(time.Time{}) != nil {
					t.Fatal("正常回退不应主动关闭连接")
				}
			})
		})
	}
}

func TestSpiderCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, peer := testSpider(t)
		conn.Config.SpiderY[8], conn.Config.SpiderY[9] = 100, 100
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		client := &http.Client{Transport: spiderTransport(func(r *http.Request) (*http.Response, error) {
			if r.Context().Done() == nil {
				t.Error("请求缺少取消信号")
			}
			// Simulate a transport blocked in a socket write, ignoring ctx.
			_, err := conn.NetConn().Write([]byte{1})
			return nil, err
		})}
		done := make(chan struct{})
		go func() {
			defer close(done)
			if err := conn.startSpider(ctx, client); !errors.Is(err, context.Canceled) {
				t.Error("回退未响应拨号取消")
			}
		}()
		synctest.Wait()
		cancel()
		<-done
		requireClosed(t, peer)
	})
}

func TestSpiderAfterHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, peer := testSpider(t)
		conn.Config.SpiderY[2], conn.Config.SpiderY[3] = 0, 0
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		resume := make(chan struct{})
		client := &http.Client{Transport: spiderTransport(func(r *http.Request) (*http.Response, error) {
			<-resume
			if r.Context().Err() != nil {
				t.Error("拨号返回后取消影响了已交接的回退请求")
			}
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		})}
		if err := conn.startSpider(ctx, client); err != nil {
			t.Fatal("回退启动失败")
		}
		cancel()
		close(resume)
		synctest.Wait()
		if peer.SetDeadline(time.Time{}) != nil {
			t.Fatal("已交接的连接被提前关闭")
		}
	})
}

func TestSpiderWorkerFailureUnblocksPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, peer := testSpider(t)
		var requests atomic.Int32
		client := &http.Client{Transport: spiderTransport(func(r *http.Request) (*http.Response, error) {
			switch requests.Add(1) {
			case 1:
				return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
			case 2:
				_, err := conn.NetConn().Write([]byte{1})
				return nil, err
			default:
				return nil, io.ErrUnexpectedEOF
			}
		})}
		if err := conn.startSpider(t.Context(), client); err != nil {
			t.Fatal("回退启动失败")
		}
		synctest.Wait()
		requireClosed(t, peer)
	})
}

func TestSpiderDelayHonorsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		if err := waitSpider(ctx, 100, 100); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("等待未按上下文超时")
		}
	})
}
