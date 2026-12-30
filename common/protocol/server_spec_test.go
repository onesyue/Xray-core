package protocol_test

import (
	"testing"

	"github.com/xtls/xray-core/common/net"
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

func TestNewServerSpecFromPBValidAndNilUser(t *testing.T) {
	spec, err := protocol.NewServerSpecFromPB(&protocol.ServerEndpoint{
		Address: net.NewIPOrDomain(net.DomainAddress("example.com")),
		Port:    443,
	})
	if err != nil || spec == nil {
		t.Fatalf("NewServerSpecFromPB(valid, nil user) = (%v, %v), want non-nil spec", spec, err)
	}
	wantDest := net.TCPDestination(net.DomainAddress("example.com"), 443)
	if spec.Destination != wantDest {
		t.Fatalf("Destination = %v, want %v", spec.Destination, wantDest)
	}
	if spec.User != nil {
		t.Fatalf("User = %v, want nil", spec.User)
	}

	if badSpec, err := protocol.NewServerSpecFromPB(&protocol.ServerEndpoint{
		Address: net.NewIPOrDomain(net.ParseAddress("127.0.0.1")),
		Port:    8443,
		User:    &protocol.User{Email: "missing-account@example.com"},
	}); err == nil || badSpec != nil {
		t.Fatalf("NewServerSpecFromPB(user with nil account) = (%v, %v), want error", badSpec, err)
	}
}
