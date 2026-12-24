package conf_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xtls/xray-core/app/geodata"
	. "github.com/xtls/xray-core/infra/conf"
)

// Build only checks that the asset is a regular file. Keep these parser tests offline.
func setupGeodataAssets(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("xray.location.asset", dir)
	for _, name := range []string{"geoip.dat", "geosite.dat"} {
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestGeodataConfig(t *testing.T) {
	setupGeodataAssets(t)

	creator := func() Buildable {
		return new(GeodataConfig)
	}

	runMultiTestCase(t, []TestCase{
		{
			Input: `{
				"cron": "0 4 * * *",
				"outbound": "proxy",
				"assets": [
					{"url": "https://example.com/geoip.dat", "file": "geoip.dat"},
					{"url": "https://example.com/geosite.dat", "file": "geosite.dat"}
				]
			}`,
			Parser: loadJSON(creator),
			Output: &geodata.Config{
				Cron:     "0 4 * * *",
				Outbound: "proxy",
				Assets: []*geodata.Asset{
					{Url: "https://example.com/geoip.dat", File: "geoip.dat"},
					{Url: "https://example.com/geosite.dat", File: "geosite.dat"},
				},
			},
		},
	})
}

func TestGeodataAssetConfig(t *testing.T) {
	setupGeodataAssets(t)

	if _, err := (&GeodataAssetConfig{
		URL:  "https://example.com/geoip.dat",
		File: "geoip.dat",
	}).Build(); err != nil {
		t.Fatal(err)
	}

	if _, err := (&GeodataAssetConfig{
		URL:  "https://example.com/geoip.dat",
		File: "missing.dat",
	}).Build(); err == nil {
		t.Fatal("expected error")
	}
}

func TestGeodataAssetConfigInvalidURL(t *testing.T) {
	setupGeodataAssets(t)

	for _, rawURL := range []string{
		"",
		"http://example.com/geoip.dat",
		"ftp://example.com/geoip.dat",
		"https:///geoip.dat",
		"https://:443/geoip.dat",
		"https://example.com:/geoip.dat",
		"https://example.com:0/geoip.dat",
		"https://example.com:65536/geoip.dat",
	} {
		if _, err := (&GeodataAssetConfig{
			URL:  rawURL,
			File: "geoip.dat",
		}).Build(); err == nil {
			t.Fatalf("expected error for %q", rawURL)
		}
	}
}

func TestGeodataDiagnosticSummary(t *testing.T) {
	cron := "0 4 * * *"
	config := &GeodataConfig{
		Cron: &cron, Outbound: "sensitive",
		Assets: []*GeodataAssetConfig{
			{URL: "https://user:sensitive@192.0.2.1:65535/sensitive?token=sensitive", File: "../sensitive.dat"},
			{URL: "https://user:sensitive@dns.invalid:bad", File: "sensitive.dat"},
			{URL: "https://sensitive.invalid"},
			nil,
		},
	}
	checkDiagnosticSummary(t, config, config.DiagnosticSummary, GeodataDiagnosticSummary{
		AssetCount: 4, InvalidAssetCount: 3, HasCron: true, HasOutbound: true,
	})
	if (*GeodataConfig)(nil).DiagnosticSummary() != (GeodataDiagnosticSummary{}) {
		t.Fatal("缺省配置应返回空摘要")
	}
	for i, asset := range config.Assets {
		input := GeodataConfig{Assets: []*GeodataAssetConfig{asset}}
		built, err := input.Build()
		if err == nil || built != nil || strings.Contains(err.Error(), "sensitive") || strings.Contains(err.Error(), "192.0.2.") {
			t.Fatalf("资源 %d 应返回不含访问凭据和文件名的错误", i)
		}
	}
}
