package command

import "testing"

func TestRejectIncompleteHandlerRequests(t *testing.T) {
	s := new(handlerServer)
	ctx := t.Context()
	if _, err := s.AddInbound(ctx, new(AddInboundRequest)); err == nil {
		t.Error("accepted missing inbound")
	}
	if _, err := s.AddOutbound(ctx, new(AddOutboundRequest)); err == nil {
		t.Error("accepted missing outbound")
	}
	if _, err := s.AlterInbound(ctx, new(AlterInboundRequest)); err == nil {
		t.Error("accepted missing inbound operation")
	}
	if _, err := s.AlterOutbound(ctx, new(AlterOutboundRequest)); err == nil {
		t.Error("accepted missing outbound operation")
	}
}
