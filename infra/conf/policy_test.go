package conf_test

import (
	"encoding/json"
	"testing"

	"github.com/xtls/xray-core/common"
	. "github.com/xtls/xray-core/infra/conf"
)

func TestPolicyNil(t *testing.T) {
	if p, err := (*Policy)(nil).Build(); err == nil || p != nil {
		t.Fatal("空用户策略应返回错误")
	}
	if p, err := (*SystemPolicy)(nil).Build(); err == nil || p != nil {
		t.Fatal("空系统策略应返回错误")
	}
	if p, err := (*PolicyConfig)(nil).Build(); err == nil || p != nil {
		t.Fatal("空策略配置应返回错误")
	}
}

func TestPolicyTimeouts(t *testing.T) {
	for _, field := range []string{"handshake", "connIdle", "uplinkOnly", "downlinkOnly"} {
		t.Run(field, func(t *testing.T) {
			var c PolicyConfig
			if json.Unmarshal([]byte(`{"levels":{"0":{"`+field+`":-1}}}`), &c) == nil {
				t.Fatal("负超时应在解码时被拒绝")
			}
		})
	}
	var c PolicyConfig
	if err := json.Unmarshal([]byte(`{"levels":{"0":null,"1":{"connIdle":0}}}`), &c); err != nil {
		t.Fatal(err)
	}
	got, err := c.Build()
	if err != nil || len(got.Level) != 1 || got.Level[1] == nil || got.System != nil {
		t.Fatal("应跳过空等级并保留未设置的系统策略")
	}
	timeout := got.Level[1].Timeout
	if timeout.ConnectionIdle == nil || timeout.ConnectionIdle.Value != 0 || timeout.Handshake != nil {
		t.Fatal("显式零超时和未设置超时应有区别")
	}
}

func TestBufferSize(t *testing.T) {
	cases := []struct {
		Input  int32
		Output int32
	}{
		{
			Input:  0,
			Output: 0,
		},
		{
			Input:  -1,
			Output: -1,
		},
		{
			Input:  1,
			Output: 1024,
		},
	}

	for _, c := range cases {
		bs := c.Input
		pConf := Policy{
			BufferSize: &bs,
		}
		p, err := pConf.Build()
		common.Must(err)
		if p.Buffer.Connection != c.Output {
			t.Error("expected buffer size ", c.Output, " but got ", p.Buffer.Connection)
		}
	}
}
