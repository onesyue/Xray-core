package log

import (
	"errors"
	"net"
	"testing"
	"time"
)

func TestMessageFormat(t *testing.T) {
	for _, tc := range []struct {
		name string
		msg  Message
		want string
	}{
		{"general", &GeneralMessage{Severity_Info, "test"}, "[Info] test"},
		{"empty", &GeneralMessage{}, "[Unknown] "},
		{"access", &AccessMessage{From: "src", To: "dst", Status: AccessAccepted}, "from src accepted dst"},
		{"rejected", &AccessMessage{From: "src", To: "dst", Status: AccessRejected, Detour: "route", Reason: errors.New("failed"), Email: "label"}, "from src rejected dst [route] failed email: label"},
		{"dns empty", &DNSLog{Server: "test", Domain: "name", Status: DNSQueried}, "test got answer: name -> []"},
		{"dns multiple", &DNSLog{Server: "test", Domain: "name", Status: DNSCacheHit, Result: []net.IP{nil, nil}, Elapsed: time.Millisecond, Error: errors.New("failed")}, "test cache HIT: name -> [<nil>, <nil>] 1ms <failed>"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.msg.String() != tc.want {
				t.Error("unexpected log format")
			}
		})
	}
}

func BenchmarkMessageString(b *testing.B) {
	for _, tc := range []struct {
		name string
		msg  Message
	}{
		{"general", &GeneralMessage{Severity_Info, "test message"}},
		{"access", &AccessMessage{From: "source", To: "target", Status: AccessAccepted, Detour: "route"}},
		{"dns", &DNSLog{Server: "server", Domain: "name", Status: DNSQueried, Result: []net.IP{nil, nil}, Elapsed: time.Millisecond}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = tc.msg.String()
			}
		})
	}
}
