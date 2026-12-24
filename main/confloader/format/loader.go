// Package format connects the Xray text config loaders and their file decoders.
package format

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/ghodss/yaml"
	"github.com/xtls/xray-core/common/cmdarg"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/infra/conf"
	jsonreader "github.com/xtls/xray-core/infra/conf/json"
	"github.com/xtls/xray-core/infra/conf/serial"
	"github.com/xtls/xray-core/main/confloader"
	yamlstream "gopkg.in/yaml.v2"
)

// Register installs the same checks for reader inputs and multi-file merges.
// Like core.RegisterConfigLoader, it is only called during package initialization.
func Register(name string, extensions ...string) error {
	format := strings.ToLower(name)
	decode := func(r io.Reader) (*conf.Config, error) {
		if err := confloader.CheckReader(r); err != nil {
			return nil, err
		}
		data, err := io.ReadAll(r)
		if err != nil {
			return nil, fmt.Errorf("failed to read %s config: %w", format, err)
		}
		return decodeConfig(format, data)
	}
	err := core.RegisterConfigLoader(&core.ConfigFormat{
		Name:      name,
		Extension: extensions,
		Loader: func(input any) (*core.Config, error) {
			switch v := input.(type) {
			case cmdarg.Arg:
				if len(v) == 0 {
					return nil, fmt.Errorf("empty %s config list", format)
				}
				return core.LoadConfig(format, v)
			case io.Reader:
				cfg, err := decode(v)
				if err != nil {
					return nil, err
				}
				built, err := cfg.Build()
				if err != nil {
					return nil, fmt.Errorf("failed to parse %s config: %w", format, err)
				}
				return built, nil
			default:
				return nil, fmt.Errorf("invalid %s config input %T", format, input)
			}
		},
	})
	if err == nil {
		serial.ReaderDecoderByFormat[format] = decode
	}
	return err
}

func decodeConfig(format string, data []byte) (*conf.Config, error) {
	switch format {
	case "toml":
		// The TOML decoder accepts a comment-only document as an empty map.
		for line := range bytes.Lines(data) {
			if line = bytes.TrimSpace(line); len(line) > 0 && line[0] != '#' {
				return serial.DecodeTOMLConfig(bytes.NewReader(data))
			}
		}
		return nil, fmt.Errorf("empty toml config")
	case "yaml":
		// YAMLToJSON consumes only the first document. Ask the same YAML
		// parser to check for another one when a stream marker is present.
		if bytes.Contains(data, []byte("---")) || bytes.Contains(data, []byte("...")) {
			stream := yamlstream.NewDecoder(bytes.NewReader(data))
			var doc any
			if err := stream.Decode(&doc); err != nil {
				return nil, fmt.Errorf("failed to read yaml config: %w", err)
			}
			if err := stream.Decode(&doc); err == nil {
				return nil, fmt.Errorf("expected a single yaml config document")
			} else if err != io.EOF {
				return nil, fmt.Errorf("failed to read trailing yaml document: %w", err)
			}
		}
		converted, err := yaml.YAMLToJSON(data)
		if err != nil {
			return nil, fmt.Errorf("failed to convert yaml to json: %w", err)
		}
		data = converted
	case "json":
		if !serial.UseStrictJSON {
			// The newline ends any line comment. An unfinished block comment
			// would silently swallow the final marker along with the input.
			r := io.MultiReader(bytes.NewReader(data), strings.NewReader("\n\x00"))
			var filtered bytes.Buffer
			if _, err := filtered.ReadFrom(&jsonreader.Reader{Reader: r}); err != nil {
				return nil, fmt.Errorf("failed to read json config: %w", err)
			}
			var ok bool
			data, ok = bytes.CutSuffix(filtered.Bytes(), []byte{'\n', 0})
			if !ok {
				return nil, fmt.Errorf("unterminated json comment")
			}
		}
	default:
		return nil, fmt.Errorf("unsupported config format %q", format)
	}

	// Unmarshal the whole document so a second value or trailing garbage fails.
	// A null document (including empty YAML) must not build a default config.
	var cfg *conf.Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		if syntax, ok := err.(*json.SyntaxError); ok && syntax.Offset <= int64(len(data)) && syntax.Offset > 0 {
			prefix := data[:syntax.Offset]
			return nil, fmt.Errorf("failed to read %s config at line %d char %d: %w", format,
				1+bytes.Count(prefix, []byte{'\n'}), len(prefix)-bytes.LastIndexByte(prefix, '\n')-1, err)
		}
		return nil, fmt.Errorf("failed to read %s config: %w", format, err)
	}
	if cfg == nil {
		return nil, fmt.Errorf("empty %s config", format)
	}
	return cfg, nil
}
