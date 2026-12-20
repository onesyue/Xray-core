package hysteria

import (
	"context"
	"net"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/proxy/hysteria/account"
)

type userConn struct {
	net.Conn
	user *protocol.MemoryUser
}

func (c userConn) User() *protocol.MemoryUser { return c.user }

func TestServerInvalidAccount(t *testing.T) {
	s := &Server{validator: account.NewValidator()}
	ctx := session.ContextWithInbound(t.Context(), &session.Inbound{})
	for _, u := range []*protocol.MemoryUser{{}, {Account: (*account.MemoryAccount)(nil)}, {Account: &account.MemoryAccount{}}} {
		require.Error(t, s.AddUser(ctx, u))
		require.Error(t, s.Process(ctx, xnet.Network_TCP, userConn{user: u}, nil))
	}
	require.Zero(t, s.GetUsersCount(ctx))
}

func TestServerClosedHandshake(t *testing.T) {
	s := &Server{policyManager: policy.DefaultManager{}}
	ctx := session.ContextWithInbound(t.Context(), &session.Inbound{})
	local, peer := net.Pipe()
	defer func() { _ = peer.Close() }()
	require.NoError(t, local.Close())
	require.Error(t, s.Process(ctx, xnet.Network_TCP, local, nil))
}

func TestServerCancelDuringHandshake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &Server{policyManager: policy.DefaultManager{}}
		ctx, cancel := context.WithCancel(session.ContextWithInbound(t.Context(), &session.Inbound{}))
		local, peer := net.Pipe()
		defer func() { _ = peer.Close() }()
		defer func() { _ = local.Close() }()
		done := make(chan error, 1)
		go func() { done <- s.Process(ctx, xnet.Network_TCP, userConn{Conn: local}, nil) }()
		synctest.Wait()
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
	})
}

func TestServerDiagnostics(t *testing.T) {
	base := session.ContextWithInbound(t.Context(), &session.Inbound{})
	ctx, snapshot := WithDiagnostics(base)
	child, other := WithDiagnostics(ctx)
	s := &Server{policyManager: policy.DefaultManager{}}
	bad := userConn{user: &protocol.MemoryUser{Email: "private@example.org"}}
	for _, c := range []context.Context{base, ctx, child} {
		err := s.Process(c, xnet.Network_TCP, bad, nil)
		require.Error(t, err)
		require.NotContains(t, err.Error(), bad.user.Email)
	}
	local, peer := net.Pipe()
	defer func() { _ = local.Close() }()
	defer func() { _ = peer.Close() }()
	go func() { _, _ = peer.Write([]byte{0}) }()
	require.Error(t, s.Process(ctx, xnet.Network_TCP, local, nil))
	require.Equal(t, DiagnosticSnapshot{AuthErrors: 1, FrameErrors: 1}, snapshot())
	require.Equal(t, DiagnosticSnapshot{AuthErrors: 1}, other())
}
