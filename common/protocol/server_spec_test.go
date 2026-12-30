package protocol_test

import (
	"testing"

	"github.com/xtls/xray-core/common/protocol"
)

func TestNewServerSpecFromPBNilAddress(t *testing.T) {
	if spec, err := protocol.NewServerSpecFromPB(nil); err == nil || spec != nil {
		t.Fatalf("NewServerSpecFromPB(nil) = (%v, %v), want error", spec, err)
	}
	if spec, err := protocol.NewServerSpecFromPB(&protocol.ServerEndpoint{Port: 443}); err == nil || spec != nil {
		t.Fatalf("NewServerSpecFromPB(nil address) = (%v, %v), want error", spec, err)
	}
}
