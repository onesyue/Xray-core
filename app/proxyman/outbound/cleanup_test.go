package outbound

import (
	"errors"
	"testing"

	"github.com/xtls/xray-core/common/mux"
	"github.com/xtls/xray-core/proxy"
)

type failingProxy struct {
	proxy.Outbound
	closes int
}

func (p *failingProxy) Close() error {
	p.closes++
	return errors.New("关闭失败")
}

func TestOutboundCloseReportsFailure(t *testing.T) {
	p := new(failingProxy)
	h := &Handler{proxy: p, mux: new(mux.ClientManager), xudp: new(mux.ClientManager)}
	if h.Close() == nil || p.closes != 1 {
		t.Fatal("未报告代理关闭失败")
	}
	if err := new(Handler).Close(); err != nil {
		t.Fatal("关闭未初始化的处理器失败")
	}
}
