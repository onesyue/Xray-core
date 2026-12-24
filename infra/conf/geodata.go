package conf

import (
	"net/url"
	"strings"

	"github.com/robfig/cron/v3"
	"github.com/xtls/xray-core/app/geodata"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/platform/filesystem"
	"google.golang.org/protobuf/proto"
)

type GeodataAssetConfig struct {
	URL  string `json:"url"`
	File string `json:"file"`
}

func (c *GeodataAssetConfig) Build() (*geodata.Asset, error) {
	if c == nil {
		return nil, errors.New("地理数据资源不能为空")
	}
	if err := validateHTTPS(c.URL); err != nil {
		return nil, err
	}
	if _, err := filesystem.StatAsset(c.File); err != nil {
		return nil, errors.New("地理数据资源文件无效或无法访问")
	}
	return &geodata.Asset{
		Url:  migrateGeodataURL(c.URL),
		File: c.File,
	}, nil
}

func migrateGeodataURL(assetURL string) string {
	if strings.HasSuffix(strings.ToLower(assetURL), ".dat") && (strings.HasPrefix(strings.ToLower(assetURL), "https://github.com/xtls/xray-rules-dat/") ||
		strings.HasPrefix(strings.ToLower(assetURL), "https://raw.githubusercontent.com/xtls/xray-rules-dat/")) {
		errors.PrintDeprecatedFeatureWarning(assetURL, assetURL+".gz")
		return assetURL + ".gz"
	}
	return assetURL
}

func validateHTTPS(s string) error {
	u, err := url.ParseRequestURI(s)
	if err != nil || u.Scheme != "https" || !validURLHost(u) {
		return errors.New("地理数据资源需要有效的 HTTPS 地址")
	}
	return nil
}

// A missing port selects the protocol default. An explicit port must be usable.
func validURLHost(u *url.URL) bool {
	if u.Hostname() == "" || strings.HasSuffix(u.Host, ":") {
		return false
	}
	if u.Port() == "" {
		return true
	}
	port, err := net.PortFromString(u.Port())
	return err == nil && port != 0
}

type GeodataConfig struct {
	Cron     *string               `json:"cron"`
	Outbound string                `json:"outbound"`
	Assets   []*GeodataAssetConfig `json:"assets"`
}

// GeodataDiagnosticSummary describes the configured sources without any locations.
type GeodataDiagnosticSummary struct {
	AssetCount        int  `json:"assetCount"`
	InvalidAssetCount int  `json:"invalidAssetCount"`
	HasCron           bool `json:"hasCron"`
	HasOutbound       bool `json:"hasOutbound"`
}

// DiagnosticSummary checks URL syntax and file presence in the config only.
// It does not access files or contact the configured servers.
func (c *GeodataConfig) DiagnosticSummary() GeodataDiagnosticSummary {
	if c == nil {
		return GeodataDiagnosticSummary{}
	}
	summary := GeodataDiagnosticSummary{
		AssetCount: len(c.Assets), HasCron: c.Cron != nil, HasOutbound: c.Outbound != "",
	}
	for _, asset := range c.Assets {
		if asset == nil || asset.File == "" || validateHTTPS(asset.URL) != nil {
			summary.InvalidAssetCount++
		}
	}
	return summary
}

func (c *GeodataConfig) Build() (proto.Message, error) {
	config := &geodata.Config{}

	if c.Cron != nil {
		if _, err := cron.ParseStandard(*c.Cron); err != nil {
			return nil, errors.New("地理数据更新计划无效")
		}
		config.Cron = *c.Cron
	}

	config.Outbound = c.Outbound

	assets := make([]*geodata.Asset, 0, len(c.Assets))
	for i, asset := range c.Assets {
		built, err := asset.Build()
		if err != nil {
			return nil, errors.New("地理数据资源索引 ", i, " 的配置无效").Base(err)
		}
		assets = append(assets, built)
	}
	config.Assets = assets

	return config, nil
}
