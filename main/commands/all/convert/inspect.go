package convert

import (
	"encoding/json"
	"os"

	"github.com/xtls/xray-core/main/commands/base"
	"github.com/xtls/xray-core/main/confloader/format"
)

var cmdInspect = &base.Command{
	CustomFlags: true,
	UsageLine:   "{{.Exec}} convert inspect [-format auto|json|yaml|toml] file [file ...]",
	Short:       "Inspect local config formats and merge order offline",
	Long: `
Inspect regular files in the given order without starting Xray, applying
environment settings, reading stdin or fetching remote sources.

Auto uses the file extension, including .jsonc and .yml. For unrecognized
extensions it tries JSON, TOML and YAML in that order. Use -format to select
one parser for every file. This checks decoding only, not runtime validity.

The JSON report assigns source IDs starting at 1. Each section lists its
sources in order, with the effective source last. Inbounds and outbounds
list the same history for each final array position. Each source's envKeys
counts its surviving environment keys. Values and tags are omitted.

    {{.Exec}} {{.LongName}} base.json routes.yaml tail.toml
`,
	Run: executeInspect,
}

func executeInspect(cmd *base.Command, args []string) {
	inputFormat := cmd.Flag.String("format", "auto", "Input format for all files")
	if err := cmd.Flag.Parse(args); err != nil {
		base.Fatalf("inspect: %s", err)
	}
	report, err := format.Inspect(cmd.Flag.Args(), *inputFormat)
	if err != nil {
		base.Fatalf("inspect: %s", err)
	}
	if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
		base.Fatalf("failed to write config report: %s", err)
	}
}
