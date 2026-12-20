package api

import (
	"testing"

	"github.com/xtls/xray-core/main/commands/base"
)

func TestParseBalancerOverride(t *testing.T) {
	for _, tc := range []struct {
		name   string
		args   []string
		target string
		valid  bool
	}{
		{"set", []string{"-b", "pool", "direct"}, "direct", true},
		{"remove", []string{"-balancer=pool", "-remove"}, "", true},
		{"literal tag", []string{"-b", "pool", "--", "-r"}, "-r", true},
		{"missing balancer", []string{"direct"}, "", false},
		{"missing target", []string{"-b", "pool"}, "", false},
		{"empty target", []string{"-b", "pool", ""}, "", false},
		{"multiple targets", []string{"-b", "pool", "a", "b"}, "", false},
		{"conflicting removal", []string{"-b", "pool", "-r", "a"}, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request, err := parseBalancerOverride(&base.Command{}, tc.args)
			if (err == nil) != tc.valid {
				t.Fatalf("request = %v, err = %v", request, err)
			}
			if tc.valid && (request.BalancerTag != "pool" || request.Target != tc.target) {
				t.Fatalf("unexpected request: %v", request)
			}
		})
	}
}
