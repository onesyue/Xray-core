package utils_test

import (
	"net/http"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/utils"
)

func TestDefaultHeaders(t *testing.T) {
	utils.TryDefaultHeadersWith(nil, "")
	header := http.Header{"User-Agent": {"custom"}}
	utils.TryDefaultHeadersWith(header, "")
	if header.Get("User-Agent") != "custom" {
		t.Fatal("自定义请求头不应被替换")
	}
}

func TestBrowserVersionsConcurrent(t *testing.T) {
	var workers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			for range 16 {
				if utils.ChromeVersion() <= 0 || utils.FirefoxVersion() <= 0 || utils.CurlVersion() == "" || utils.SafariVersion() == "" {
					t.Error("浏览器版本无效")
					return
				}
			}
		})
	}
	workers.Wait()
}
