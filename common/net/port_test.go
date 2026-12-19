package net_test

import (
	"slices"
	"testing"

	. "github.com/xtls/xray-core/common/net"
)

func TestPortRangeContains(t *testing.T) {
	portRange := &PortRange{
		From: 53,
		To:   53,
	}

	if !portRange.Contains(Port(53)) {
		t.Error("expected port range containing 53, but actually not")
	}
}

func TestPortRangeBoundaries(t *testing.T) {
	invalid := []*PortRange{nil, {From: 2, To: 1}, {From: 65536, To: 65537}, {To: ^uint32(0)}}
	for _, r := range invalid {
		if r.Contains(0) || r.Contains(1) || r.Contains(65535) {
			t.Fatalf("invalid range %v matched a port", r)
		}
	}
	list := &PortList{Range: invalid}
	if m := PortListFromProto(list); len(m) == 0 || m.Contains(0) || m.Contains(1) || m.Contains(65535) {
		t.Fatalf("invalid ranges became a wildcard or matched a port: %v", m)
	}
	list.Range = append(list.Range, SinglePortRange(0), &PortRange{From: 65534, To: 65535})
	if got := list.Ports(); !slices.Equal(got, []uint32{0, 65534, 65535}) {
		t.Fatalf("Ports() = %v", got)
	}
	if m := PortListFromProto(list); !m.Contains(0) || !m.Contains(65535) || m.Contains(1) {
		t.Fatalf("unexpected port matches: %v", m)
	}
}
