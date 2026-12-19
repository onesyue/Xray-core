package dns

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xtls/xray-core/features/dns"
	"golang.org/x/net/dns/dnsmessage"
)

// All three transports use identical, deterministic A and AAAA answers.
// Count wire requests so repeated identical answers cannot mask a cache miss.
type loopbackDNS struct {
	requests atomic.Int32
}

func (up *loopbackDNS) reply(payload []byte) ([]byte, error) {
	up.requests.Add(1)
	var msg dnsmessage.Message
	if err := msg.Unpack(payload); err != nil {
		return nil, err
	}
	if msg.Response || len(msg.Questions) != 1 || msg.Questions[0].Name.String() != testDomain {
		return nil, io.ErrUnexpectedEOF
	}
	q := msg.Questions[0]
	answer := dnsmessage.Resource{Header: dnsmessage.ResourceHeader{Name: q.Name, Class: q.Class, TTL: 60}}
	switch q.Type {
	case dnsmessage.TypeA:
		answer.Body = &dnsmessage.AResource{A: [4]byte{3: 1}}
	case dnsmessage.TypeAAAA:
		answer.Body = &dnsmessage.AAAAResource{AAAA: [16]byte{15: 2}}
	default:
		return nil, io.ErrUnexpectedEOF
	}
	msg.Response = true
	msg.Answers = []dnsmessage.Resource{answer}
	msg.Additionals = nil
	return msg.Pack()
}

func (up *loopbackDNS) serveFrame(rw io.ReadWriteCloser) {
	defer rw.Close()
	query, err := readDNSFrame(rw)
	if err != nil {
		return
	}
	answer, err := up.reply(query)
	if err != nil {
		return
	}
	_, _ = rw.Write(append(binary.BigEndian.AppendUint16(nil, uint16(len(answer))), answer...))
}

func (up *loopbackDNS) check(t *testing.T, s Server, opt dns.IPOption, timeout time.Duration, checkCache bool) {
	t.Helper()
	var widths []int
	if opt.IPv4Enable {
		widths = append(widths, net.IPv4len)
	}
	if opt.IPv6Enable {
		widths = append(widths, net.IPv6len)
	}
	query := func(timeout time.Duration) []net.IP {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), timeout)
		defer cancel()
		ips, ttl, err := s.QueryIP(ctx, testDomain, opt)
		if err != nil || ttl == 0 || len(ips) != len(widths) {
			t.Fatal("unexpected resolution result")
		}
		for i, ip := range ips {
			if len(ip) != widths[i] {
				t.Fatal("wrong response family")
			}
		}
		return ips
	}
	first := query(timeout)
	if checkCache {
		second := query(5 * time.Second)
		if !slices.EqualFunc(first, second, net.IP.Equal) {
			t.Fatal("cache changed response")
		}
	}
	if int(up.requests.Load()) != len(widths) {
		t.Fatal("unexpected upstream query count")
	}
}
