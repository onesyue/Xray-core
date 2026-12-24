package convert

import (
	"testing"

	"github.com/xtls/xray-core/main/commands/base"
)

func TestParseJSONInput(t *testing.T) {
	for _, tc := range []struct {
		name   string
		args   []string
		input  string
		inject bool
	}{
		{"stdin", []string{"-t", "stdin:"}, "stdin:", true},
		{"long flag", []string{"-type", "user.tmsg"}, "user.tmsg", true},
		{"literal flag", []string{"--", "-t"}, "-t", false},
		{"missing", nil, "", false},
		{"empty", []string{""}, "", false},
		{"extra", []string{"a", "b"}, "", false},
		{"trailing flag", []string{"a", "-type"}, "", false},
		{"invalid bool", []string{"-t=maybe", "a"}, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input, inject, err := parseJSONInput(&base.Command{}, tc.args)
			if (err != nil) != (tc.input == "") || input != tc.input || inject != tc.inject {
				t.Fatalf("input = %q, inject = %v, err = %v", input, inject, err)
			}
		})
	}
}
