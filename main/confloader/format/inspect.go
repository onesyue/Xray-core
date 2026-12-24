package format

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/infra/conf"
)

// Source identifies one occurrence of a file in merge order.
type Source struct {
	ID         int    `json:"id"`
	Path       string `json:"path"`
	Format     string `json:"format"`
	DetectedBy string `json:"detectedBy"`
	EnvKeys    int    `json:"envKeys,omitempty"`
}

// Report lists source IDs in override order, with the effective source last.
// Inbounds and outbounds are indexed by their final position in the merge.
type Report struct {
	Sources   []Source         `json:"sources"`
	Sections  map[string][]int `json:"sections"`
	Inbounds  [][]int          `json:"inbounds,omitempty"`
	Outbounds [][]int          `json:"outbounds,omitempty"`
}

// Inspect decodes local files without invoking the external loader, building
// a runtime config, applying its environment or printing its contents.
func Inspect(paths []string, format string) (*Report, error) {
	if len(paths) == 0 {
		return nil, fmt.Errorf("expected at least one local config file")
	}
	format = strings.ToLower(format)
	if format != "auto" {
		format = core.GetFormatByExtension(format)
		if format == "" || format == "protobuf" {
			return nil, fmt.Errorf("expected -format auto, json, yaml or toml")
		}
	}

	report := &Report{Sections: make(map[string][]int)}
	env := make(map[string]int)
	var inbounds, outbounds tagOrigins
	for i, path := range paths {
		id := i + 1
		source := Source{ID: id, Path: path, Format: format}
		cfg, err := source.decode()
		if err != nil {
			return nil, fmt.Errorf("source %d: %w", id, err)
		}
		report.Sources = append(report.Sources, source)
		for key := range cfg.Env {
			env[key] = i
		}
		for section, present := range replacedSections(cfg) {
			if present {
				report.Sections[section] = append(report.Sections[section], id)
			}
		}

		in := make([]string, len(cfg.InboundConfigs))
		for j, item := range cfg.InboundConfigs {
			in[j] = item.Tag
		}
		inbounds.merge(in, id, false)
		out := make([]string, len(cfg.OutboundConfigs))
		for j, item := range cfg.OutboundConfigs {
			out[j] = item.Tag
		}
		outbounds.merge(out, id, !strings.Contains(strings.ToLower(path), "tail"))
	}
	for _, index := range env {
		report.Sources[index].EnvKeys++
	}
	report.Inbounds, report.Outbounds = inbounds.ids, outbounds.ids
	return report, nil
}

func (s *Source) decode() (*conf.Config, error) {
	path := s.Path
	normalized := strings.ReplaceAll(path, `\`, "/")
	if path == "" || path == "stdin:" || strings.HasPrefix(path, "@") ||
		strings.HasPrefix(normalized, "//") ||
		strings.Contains(normalized[len(filepath.VolumeName(path)):], ":/") {
		return nil, fmt.Errorf("expected a local config file")
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%q is not a regular file", path)
	}

	s.DetectedBy = "flag"
	if s.Format == "auto" {
		s.Format = core.GetFormat(path)
		s.DetectedBy = "extension"
		if s.Format == "protobuf" {
			return nil, fmt.Errorf("%q: protobuf configs cannot be merged", path)
		}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if s.Format == "" {
		// JSON is also valid YAML. Prefer the more specific syntax first.
		for _, candidate := range []string{"json", "toml", "yaml"} {
			if cfg, err := decodeConfig(candidate, data); err == nil {
				s.Format, s.DetectedBy = candidate, "content"
				return cfg, nil
			}
		}
		return nil, fmt.Errorf("%q: cannot detect config format", path)
	}
	cfg, err := decodeConfig(s.Format, data)
	if err != nil {
		// Parser errors may quote secrets from the input.
		return nil, fmt.Errorf("%q: invalid %s config", path, s.Format)
	}
	return cfg, nil
}

// These sections are replaced as a unit in conf.Config.Override. The other
// three fields merge by environment key or tag and need individual tracking.
func replacedSections(c *conf.Config) map[string]bool {
	return map[string]bool{
		"transport": c.Transport != nil, "log": c.LogConfig != nil,
		"routing": c.RouterConfig != nil, "dns": c.DNSConfig != nil,
		"policy": c.Policy != nil, "api": c.API != nil,
		"metrics": c.Metrics != nil, "stats": c.Stats != nil,
		"reverse": c.Reverse != nil, "fakeDns": c.FakeDNS != nil,
		"observatory": c.Observatory != nil, "burstObservatory": c.BurstObservatory != nil,
		"version": c.Version != nil, "geodata": c.Geodata != nil,
	}
}

// Track tags privately. Calling conf.Config.Override here would log their
// values to stdout and mix runtime log messages into the JSON report.
type tagOrigins struct {
	tags []string
	ids  [][]int
}

func (o *tagOrigins) merge(tags []string, id int, prepend bool) {
	var front tagOrigins
	for _, tag := range tags {
		if id > 1 {
			if pos := slices.Index(o.tags, tag); pos >= 0 {
				history := o.ids[pos]
				if history[len(history)-1] != id {
					o.ids[pos] = append(history, id)
				}
				continue
			}
		}
		// Override defers new non-tail outbounds until the whole file has
		// been processed, but makes appended entries available immediately.
		dest := o
		if prepend {
			dest = &front
		}
		dest.tags = append(dest.tags, tag)
		dest.ids = append(dest.ids, []int{id})
	}
	if len(front.tags) > 0 {
		o.tags = append(front.tags, o.tags...)
		o.ids = append(front.ids, o.ids...)
	}
}
