package toml

import (
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/main/confloader/format"
)

func init() {
	common.Must(format.Register("TOML", "toml"))
}
