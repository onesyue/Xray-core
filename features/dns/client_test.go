package dns_test

import (
	"fmt"
	"testing"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/features/dns"
)

func TestRCodeFromError(t *testing.T) {
	var missing *errors.Error
	for _, tc := range []struct {
		name string
		err  error
		want uint16
	}{
		{"nil", nil, 0},
		{"typed nil", missing, 0},
		{"wrapped typed nil", fmt.Errorf("lookup: %w", missing), 0},
		{"empty response", dns.ErrEmptyResponse, 0},
		{"direct", dns.RCodeError(3), 3},
		{"wrapped", errors.New("lookup").Base(fmt.Errorf("server: %w", dns.RCodeError(2))), 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := dns.RCodeFromError(tc.err); got != tc.want {
				t.Fatalf("RCodeFromError() = %d, want %d", got, tc.want)
			}
		})
	}
}
