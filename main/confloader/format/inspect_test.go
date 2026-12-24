package format_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/xtls/xray-core/main/confloader/format"
)

func writeConfig(t *testing.T, dir, name, data string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestInspect(t *testing.T) {
	t.Setenv("XRAY_INSPECT_TEST", "unchanged")
	t.Chdir(t.TempDir())
	dir := "."
	base := writeConfig(t, dir, "base.JSONC", `{
		"log": {}, "dns": {},
		"env": {"XRAY_INSPECT_TEST":"secret", "PRESERVED":"secret"},
		"inbounds": [{"tag":"private-in"}],
		"outbounds": [{"tag":"private-a"}, {"tag":"private-b"}]
	}`)
	second := writeConfig(t, dir, "next.YML", `
log: {}
env: {XRAY_INSPECT_TEST: secret2}
inbounds:
  - tag: private-in
  - tag: private-in2
outbounds:
  - tag: private-b
  - tag: private-c
  - tag: private-d
`)
	last := writeConfig(t, dir, "TAIL.toml", `
[log]
[[outbounds]]
tag = "private-c"
[[outbounds]]
tag = "private-e"
`)
	got, err := format.Inspect([]string{base, second, last}, "auto")
	if err != nil {
		t.Fatal(err)
	}
	want := &format.Report{
		Sources: []format.Source{
			{ID: 1, Path: base, Format: "json", DetectedBy: "extension", EnvKeys: 1},
			{ID: 2, Path: second, Format: "yaml", DetectedBy: "extension", EnvKeys: 1},
			{ID: 3, Path: last, Format: "toml", DetectedBy: "extension"},
		},
		Sections:  map[string][]int{"log": {1, 2, 3}, "dns": {1}},
		Inbounds:  [][]int{{1, 2}, {2}},
		Outbounds: [][]int{{2, 3}, {2}, {1}, {1, 2}, {3}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	if os.Getenv("XRAY_INSPECT_TEST") != "unchanged" {
		t.Fatal("inspection applied the environment")
	}
	data, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"private-", "secret", "XRAY_INSPECT_TEST", "PRESERVED"} {
		if strings.Contains(string(data), value) {
			t.Fatalf("report exposed %q", value)
		}
	}
}

func TestInspectDetection(t *testing.T) {
	for _, tc := range []struct {
		name, file, data, flag, format, by string
	}{
		{"json before yaml", "config", "{}", "auto", "json", "content"},
		{"yaml", "config.conf", "log: {}", "auto", "yaml", "content"},
		{"toml", "config", "[log]", "AUTO", "toml", "content"},
		{"explicit", "config.json", "log: {}", "YML", "yaml", "flag"},
		{"empty table", "config.yaml", "---\n{}\n", "auto", "yaml", "extension"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			path := writeConfig(t, t.TempDir(), tc.file, tc.data)
			report, err := format.Inspect([]string{path}, tc.flag)
			if err != nil {
				t.Fatal(err)
			}
			if s := report.Sources[0]; s.Format != tc.format || s.DetectedBy != tc.by {
				t.Fatalf("unexpected detection: %+v", s)
			}
			if data, err := os.ReadFile(path); err != nil || string(data) != tc.data {
				t.Fatalf("source changed: %v", err)
			}
		})
	}
}

func TestInspectErrors(t *testing.T) {
	dir := t.TempDir()
	base := writeConfig(t, dir, "base.json", "{}")
	for _, tc := range []struct {
		name   string
		paths  []string
		format string
	}{
		{"missing", nil, "auto"},
		{"empty path", []string{""}, "auto"},
		{"directory", []string{dir}, "auto"},
		{"empty format", []string{base}, ""},
		{"bad format", []string{base}, "invalid"},
		{"stdin", []string{"stdin:"}, "auto"},
		{"https", []string{"https://secret.invalid/a.json"}, "auto"},
		{"unix URL", []string{"http+unix:///secret.sock/config"}, "auto"},
		{"unix path", []string{"/secret.sock:/config"}, "auto"},
		{"abstract socket", []string{"@secret"}, "auto"},
		{"network share", []string{`\\secret\share\config`}, "auto"},
		{"mixed separators", []string{`/\secret/share/config`}, "auto"},
		{"protobuf", []string{writeConfig(t, dir, "binary.pb", "{}")}, "auto"},
		{"malformed", []string{base, writeConfig(t, dir, "second.json", `{"log":"secret"}`)}, "auto"},
		{"no match", []string{writeConfig(t, dir, "unknown", "")}, "auto"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := format.Inspect(tc.paths, tc.format)
			if err == nil || got != nil || strings.Contains(err.Error(), "secret") {
				t.Fatalf("report = %+v, err = %v", got, err)
			}
			if len(tc.paths) > 1 && !strings.Contains(err.Error(), "source 2") {
				t.Fatalf("missing failing source: %v", err)
			}
		})
	}
}
