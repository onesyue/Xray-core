package session_test

import (
	"context"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
)

func TestMuxSubContextIsolation(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	parent = session.ContextWithAllowedNetwork(parent, net.Network_UDP)
	parent = session.ContextWithOutbounds(parent, []*session.Outbound{{Tag: "parent"}})
	content := &session.Content{Protocol: "http", SkipDNSResolve: true}
	content.SetAttribute("host", "example.com")
	parent = session.ContextWithContent(parent, content)

	a := session.SubContextFromMuxInbound(parent)
	b := session.SubContextFromMuxInbound(parent)
	ac := session.ContentFromContext(a)
	if ac.Protocol != "http" || !ac.SkipDNSResolve || ac.Attribute("host") != "example.com" ||
		session.AllowedNetworkFromContext(a) != net.Network_UDP {
		t.Fatal("child lost parent metadata")
	}
	ac.SetAttribute("host", "child.example")
	session.OutboundsFromContext(a)[0].Tag = "child"
	if content.Attribute("host") != "example.com" || session.ContentFromContext(b).Attribute("host") != "example.com" ||
		session.OutboundsFromContext(parent)[0].Tag != "parent" || session.OutboundsFromContext(b)[0].Tag != "" {
		t.Fatal("child modified parent or sibling")
	}
	cancel()
	if a.Err() != context.Canceled || b.Err() != context.Canceled {
		t.Fatal("parent cancellation did not propagate")
	}
}

func TestForcedOutboundTagConcurrentChildren(t *testing.T) {
	parent := session.SetForcedOutboundTagToContext(context.Background(), "parent")
	var wg sync.WaitGroup
	for _, tag := range []string{"one", "two", "three"} {
		wg.Go(func() {
			child := session.SetForcedOutboundTagToContext(parent, tag)
			cleared := session.SetForcedOutboundTagToContext(child, "")
			if session.GetForcedOutboundTagFromContext(child) != tag || session.GetForcedOutboundTagFromContext(cleared) != "" {
				t.Errorf("tag %q leaked across contexts", tag)
			}
		})
	}
	wg.Wait()
	if got := session.GetForcedOutboundTagFromContext(parent); got != "parent" {
		t.Fatalf("parent tag = %q", got)
	}
}
