package format_test

import (
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/xtls/xray-core/common/cmdarg"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/infra/conf/serial"
	"github.com/xtls/xray-core/main/confloader"
	_ "github.com/xtls/xray-core/main/json"
	_ "github.com/xtls/xray-core/main/toml"
	_ "github.com/xtls/xray-core/main/yaml"
)

func TestReaderConfigs(t *testing.T) {
	for _, tc := range []struct {
		name, valid, malformed string
	}{
		{"json", "{}", `{"log":`},
		{"yaml", "log: {}", "log: ["},
		{"toml", "[log]", "log = ["},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if cfg, err := core.LoadConfig(tc.name, strings.NewReader(tc.valid)); err != nil || cfg == nil {
				t.Fatalf("valid config: %v", err)
			}
			for _, bad := range []struct {
				name string
				r    io.Reader
			}{
				{"malformed", strings.NewReader(tc.malformed)},
				{"empty", strings.NewReader("")},
				{"blank", strings.NewReader(" \n\t")},
				{"comment", strings.NewReader("# comment\n")},
				{"nil", nil},
				{"typed nil", (*strings.Reader)(nil)},
			} {
				t.Run(bad.name, func(t *testing.T) {
					if cfg, err := core.LoadConfig(tc.name, bad.r); err == nil || cfg != nil {
						t.Fatalf("expected load error, got %v, %v", cfg, err)
					}
				})
			}
			readErr := errors.New("read stopped")
			r := io.MultiReader(strings.NewReader(tc.valid), iotest.ErrReader(readErr))
			if cfg, err := core.LoadConfig(tc.name, r); cfg != nil || !errors.Is(err, readErr) {
				t.Fatalf("lost reader error: %v", err)
			}
		})
	}
}

func TestJSONDocument(t *testing.T) {
	for _, text := range []string{"null", "{} {}", "{} invalid", "{} /* unfinished", "{} /"} {
		if cfg, err := core.LoadConfig("json", strings.NewReader(text)); err == nil || cfg != nil {
			t.Fatalf("accepted %q", text)
		}
	}
	const commented = "/* header */ {\n // comment\n } # end"
	if _, err := core.LoadConfig("json", strings.NewReader(commented)); (err != nil) != serial.UseStrictJSON {
		t.Fatalf("strict = %v, comment error = %v", serial.UseStrictJSON, err)
	}
}

func TestFileConfigErrors(t *testing.T) {
	original := confloader.EffectiveConfigFileLoader
	t.Cleanup(func() { confloader.EffectiveConfigFileLoader = original })
	readErr := errors.New("file unavailable")
	for _, tc := range []struct {
		name, source string
		reader       io.Reader
		err          error
	}{
		{"nil", "bad.json", nil, nil},
		{"typed nil", "bad.yml", (*strings.Reader)(nil), nil},
		{"read", "bad.toml", nil, readErr},
		{"json", "bad.jsonc", strings.NewReader("{}{}"), nil},
		{"malformed json", "bad.json", strings.NewReader(`{"log":`), nil},
		{"malformed yaml", "bad.yaml", strings.NewReader("log: ["), nil},
		{"trailing yaml", "bad.yaml", strings.NewReader("log: {}\n---\nlog: ["), nil},
		{"malformed toml", "bad.toml", strings.NewReader("log = ["), nil},
		{"yaml", "bad.yml", strings.NewReader("  "), nil},
		{"toml", "bad.toml", strings.NewReader(""), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			confloader.EffectiveConfigFileLoader = func(file string) (io.Reader, error) {
				if file == "base.json" {
					return strings.NewReader("{}"), nil
				}
				return tc.reader, tc.err
			}
			cfg, err := core.LoadConfig("auto", cmdarg.Arg{"base.json", tc.source})
			if cfg != nil || err == nil || !strings.Contains(err.Error(), tc.source) {
				t.Fatalf("missing source in error: %v", err)
			}
			if tc.err != nil && !errors.Is(err, tc.err) {
				t.Fatalf("lost cause: %v", err)
			}
		})
	}
}
