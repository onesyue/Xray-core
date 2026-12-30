package internet

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/features/dns"
)

type lookupLogHandler struct {
	lines *[]string
}

func (h lookupLogHandler) Handle(msg log.Message) {
	*h.lines = append(*h.lines, msg.String())
}

type discardLogHandler struct{}

func (discardLogHandler) Handle(log.Message) {}

func TestDialSystemLookupFailureLogsDomain(t *testing.T) {
	const (
		domain = "lookup-failure.invalid"
		reason = "resolver refused"
	)
	previousDNS := dnsClient
	t.Cleanup(func() { dnsClient = previousDNS })
	dnsClient = dialDNS{lookup: func(dns.IPOption) ([]net.IP, error) {
		return nil, errors.New(reason)
	}}

	previousLog := log.HandlerForSeverity(log.Severity_Debug)
	var records []string
	log.RegisterHandler(lookupLogHandler{lines: &records})
	t.Cleanup(func() {
		if previousLog != nil {
			log.RegisterHandler(previousLog)
			return
		}
		log.RegisterHandler(discardLogHandler{})
	})

	dest := net.TCPDestination(net.DomainAddress(domain), 1)
	wantForce := "failed to resolve ip for: " + domain
	wantContinue := wantForce + ", but continue due to USEIP* strategy"

	t.Run("force", func(t *testing.T) {
		records = nil
		installTestDialer(t, func(context.Context, net.Destination, *SocketConfig) (net.Conn, error) {
			t.Fatal("dialed after forced lookup failure")
			return nil, nil
		})
		conn, err := DialSystem(t.Context(), dest, &SocketConfig{DomainStrategy: DomainStrategy_FORCE_IP})
		if conn != nil || err == nil || err.Error() != reason {
			t.Fatalf("conn %T, err %v", conn, err)
		}
		assertLookupLog(t, records, "Error", wantForce, reason)
	})
	t.Run("continue", func(t *testing.T) {
		records = nil
		installTestDialer(t, func(_ context.Context, got net.Destination, _ *SocketConfig) (net.Conn, error) {
			if got.Address.String() != domain || got.Port != 1 {
				t.Fatalf("destination %s", got.String())
			}
			return new(countedConn), nil
		})
		conn, err := DialSystem(t.Context(), dest, &SocketConfig{DomainStrategy: DomainStrategy_USE_IP})
		if err != nil || conn == nil {
			t.Fatalf("conn %T, err %v", conn, err)
		}
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
		assertLookupLog(t, records, "Info", wantContinue, reason)
	})
}

func assertLookupLog(t *testing.T, records []string, severity, body, reason string) {
	t.Helper()
	if len(records) != 1 {
		t.Fatalf("logs %#v", records)
	}
	got := records[0]
	prefix := "[" + severity + "] "
	if !strings.HasPrefix(got, prefix) {
		t.Fatalf("log %q", got)
	}
	_, after, ok := strings.Cut(strings.TrimPrefix(got, prefix), ": ")
	if !ok || after != body+" > "+reason || strings.Contains(after, ":1") {
		t.Fatalf("log %q", got)
	}
}
