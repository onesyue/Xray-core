package command

import (
	"testing"

	"github.com/xtls/xray-core/app/proxyman/inbound"
	"github.com/xtls/xray-core/app/proxyman/outbound"
	"github.com/xtls/xray-core/common/protocol"
)

func TestMissingHandlerInputs(t *testing.T) {
	ctx := t.Context()
	s := new(handlerServer)
	for _, request := range []*AddInboundRequest{nil, {}} {
		if _, err := s.AddInbound(ctx, request); err == nil {
			t.Fatal("接受了空入站配置")
		}
	}
	for _, request := range []*AddOutboundRequest{nil, {}} {
		if _, err := s.AddOutbound(ctx, request); err == nil {
			t.Fatal("接受了空出站配置")
		}
	}
	for _, request := range []*AlterInboundRequest{nil, {}} {
		if _, err := s.AlterInbound(ctx, request); err == nil {
			t.Fatal("接受了空入站操作")
		}
	}
	for _, request := range []*AlterOutboundRequest{nil, {}} {
		if _, err := s.AlterOutbound(ctx, request); err == nil {
			t.Fatal("接受了空出站操作")
		}
	}
	for _, op := range []*AddUserOperation{nil, {}, {User: &protocol.User{}}} {
		if err := op.ApplyInbound(ctx, nil); err == nil {
			t.Fatal("接受了无效用户操作")
		}
	}
	if err := (*RemoveUserOperation)(nil).ApplyInbound(ctx, nil); err == nil {
		t.Fatal("接受了空移除操作")
	}
	if _, err := getInbound((*inbound.AlwaysOnInboundHandler)(nil)); err == nil {
		t.Fatal("接受了空入站处理器")
	}
	if _, err := getInbound(new(inbound.AlwaysOnInboundHandler)); err == nil {
		t.Fatal("接受了空代理")
	}
}

func TestEmptyLookupAndRemoval(t *testing.T) {
	ctx := t.Context()
	s := &handlerServer{ihm: new(inbound.Manager), ohm: new(outbound.Manager)}
	if _, err := s.RemoveInbound(ctx, nil); err == nil {
		t.Fatal("无标签仍能移除入站")
	}
	if _, err := s.RemoveOutbound(ctx, nil); err == nil {
		t.Fatal("无标签仍能移除出站")
	}
	if _, err := s.GetInboundUsers(ctx, nil); err == nil {
		t.Fatal("无标签仍能读取用户")
	}
	if _, err := s.GetInboundUsersCount(ctx, nil); err == nil {
		t.Fatal("无标签仍能读取用户数")
	}
	if got, err := s.ListInbounds(ctx, nil); err != nil || len(got.Inbounds) != 0 {
		t.Fatal("入站列表不符")
	}
	if got, err := s.ListOutbounds(ctx, nil); err != nil || len(got.Outbounds) != 0 {
		t.Fatal("出站列表不符")
	}
}
