package geodata

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/routing"
)

type syntheticTransport struct {
	status int
	body   string
}

func (r syntheticTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: r.status,
		Body:       io.NopCloser(strings.NewReader(r.body)),
	}, nil
}

func TestDownloadRejectsIncompleteAsset(t *testing.T) {
	for _, tc := range []struct {
		name     string
		response syntheticTransport
	}{
		{"partial", syntheticTransport{http.StatusPartialContent, "fragment"}},
		{"empty", syntheticTransport{http.StatusOK, ""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("xray.location.asset", dir)
			const name = "test.dat"
			target := filepath.Join(dir, name)
			if err := os.WriteFile(target, []byte("original"), 0o600); err != nil {
				t.Fatal(err)
			}
			d := &downloader{ctx: context.Background(), httpsClient: &http.Client{Transport: tc.response}}
			if _, err := d.downloadOne(&Asset{Url: "http://synthetic.invalid/asset", File: name}); err == nil {
				t.Fatal("incomplete download staged")
			}
			if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 {
				t.Fatal("staged file leaked")
			}
			if body, err := os.ReadFile(target); err != nil || string(body) != "original" {
				t.Fatal("asset changed")
			}
		})
	}
}

func TestSwapRejectsDirectoryAndRollsBack(t *testing.T) {
	dir := t.TempDir()
	write := func(name, value string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	folder := filepath.Join(dir, "folder")
	if err := os.Mkdir(folder, 0o700); err != nil {
		t.Fatal(err)
	}
	marker := write("folder/marker", "kept")
	original := write("asset", "original")
	stages := []stage{
		{target: original, temp: write("first", "new")},
		{target: folder, temp: write("second", "new")},
	}
	if _, err := swapAll(stages); err == nil {
		t.Fatal("directory was replaced")
	}
	for path, want := range map[string]string{marker: "kept", original: "original"} {
		if body, err := os.ReadFile(path); err != nil || string(body) != want {
			t.Error("rollback did not preserve original contents")
		}
	}
}

func TestNilAssetInputs(t *testing.T) {
	ctx := context.Background()
	if _, err := New(ctx, nil); err == nil {
		t.Error("nil config accepted")
	}
	if _, err := New(ctx, &Config{Assets: []*Asset{nil}}); err != nil {
		t.Error("disabled reload should ignore assets")
	}
	if _, err := New(ctx, &Config{Cron: "@hourly", Assets: []*Asset{nil}}); err == nil {
		t.Error("nil scheduled asset accepted")
	}
	if _, err := new(downloader).downloadOne(nil); err == nil {
		t.Error("nil download accepted")
	}
}

type syntheticDispatcher struct{ routing.Dispatcher }

func (*syntheticDispatcher) Type() any { return routing.DispatcherType() }

func TestDownloaderWaitsForDispatcher(t *testing.T) {
	s := new(core.Instance)
	g := &Instance{assets: []*Asset{{File: "test.dat"}}}
	ctx := context.Background()
	if _, err := New(ctx, &Config{Cron: "@hourly", Assets: g.assets}); err == nil {
		t.Error("scheduled download accepted without a core instance")
	}
	if err := g.bindDownloader(ctx, s, ""); err != nil {
		t.Fatal(err)
	}
	if g.downloader != nil || g.Start() == nil {
		t.Fatal("started before dispatcher registration")
	}
	if err := s.AddFeature(&syntheticDispatcher{}); err != nil {
		t.Fatal(err)
	}
	if err := g.Start(); err != nil || g.downloader == nil {
		t.Fatal("downloader was not initialized on deferred registration")
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
}
