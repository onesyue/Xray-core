package conf_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/observatory/burst"
	. "github.com/xtls/xray-core/infra/conf"
)

func TestObservatoryConfig(t *testing.T) {
	if got, err := (*ObservatoryConfig)(nil).Build(); err == nil || got != nil {
		t.Fatal("空观测配置应返回错误")
	}
	if got, err := new(ObservatoryConfig).Build(); err != nil || got == nil {
		t.Fatal("空对象应保留默认观测配置")
	}
	c := ObservatoryConfig{ProbeInterval: -1}
	if got, err := c.Build(); err == nil || got != nil {
		t.Fatal("负探测间隔应返回错误")
	}
}

func TestBurstObservatoryConfig(t *testing.T) {
	for _, tc := range []struct {
		name, input string
		invalid     bool
		timeout     time.Duration
	}{
		{"缺少探测配置", `{}`, true, 0},
		{"空探测配置", `{"pingConfig":null}`, true, 0},
		{"负超时", `{"pingConfig":{"timeout":"-1ns"}}`, true, 0},
		{"负间隔", `{"pingConfig":{"interval":"-1s"}}`, true, 0},
		{"默认值", `{"pingConfig":{}}`, false, 0},
		{"显式零值", `{"pingConfig":{"timeout":"0s","interval":"0s"}}`, false, 0},
		{"有效超时", `{"pingConfig":{"timeout":"250ms"}}`, false, 250 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var c BurstObservatoryConfig
			if err := json.Unmarshal([]byte(tc.input), &c); err != nil {
				t.Fatal(err)
			}
			got, err := c.Build()
			if tc.invalid {
				if err == nil || got != nil {
					t.Fatal("无效探测配置应返回错误")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			ping := got.(*burst.Config).PingConfig
			if ping.Timeout != int64(tc.timeout) || ping.Interval != 0 || ping.HttpMethod != "HEAD" {
				t.Fatal("超时或探测默认值不正确")
			}
		})
	}
}
