package dns

import (
	"errors"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/xtls/xray-core/features/dns"
	"golang.org/x/net/dns/dnsmessage"
)

func testRequest(t *testing.T) *dnsRequest {
	t.Helper()
	reqs, err := buildReqMsgs(testDomain, dns.IPOption{IPv4Enable: true}, func() uint16 { return 7 }, nil)
	if err != nil {
		t.Fatal(err)
	}
	return reqs[0]
}

func testReply(req *dnsRequest) dnsmessage.Message {
	q := req.msg.Questions[0]
	return dnsmessage.Message{
		Header:    dnsmessage.Header{ID: req.msg.ID, Response: true},
		Questions: []dnsmessage.Question{q},
		Answers: []dnsmessage.Resource{{
			Header: dnsmessage.ResourceHeader{Name: q.Name, Class: q.Class, TTL: 60},
			Body:   &dnsmessage.AResource{},
		}},
	}
}

func packReply(t *testing.T, m dnsmessage.Message) []byte {
	t.Helper()
	b, err := m.Pack()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestResponseLifetime(t *testing.T) {
	req := testRequest(t)
	for _, tc := range []struct {
		name         string
		code         dnsmessage.RCode
		answer       bool
		ttl, minimum uint32
		want         time.Duration
		wantErr      error
	}{
		{"positive", 0, true, 10, 0, 10 * time.Second, nil},
		{"zero", 0, true, 0, 0, 0, nil},
		{"high bit", 0, true, 1 << 31, 0, 0, nil},
		{"max valid", 0, true, math.MaxInt32, 0, math.MaxInt32 * time.Second, nil},
		{"NODATA", 0, false, 45, 7, 7 * time.Second, dns.ErrEmptyResponse},
		{"NXDOMAIN", dnsmessage.RCodeNameError, false, 5, 12, 5 * time.Second, dns.RCodeError(dnsmessage.RCodeNameError)},
		{"no SOA", 0, false, 0, 0, 0, dns.ErrEmptyResponse},
		{"zero minimum", 0, false, 9, 0, 0, dns.ErrEmptyResponse},
		{"SERVFAIL", dnsmessage.RCodeServerFailure, false, 12, 8, 0, dns.RCodeError(dnsmessage.RCodeServerFailure)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := testReply(req)
				m.RCode = tc.code
				h := m.Answers[0].Header
				h.TTL = tc.ttl
				if tc.answer {
					m.Answers[0].Header = h
				} else {
					m.Answers = nil
					if tc.ttl > 0 {
						m.Authorities = []dnsmessage.Resource{{Header: h, Body: &dnsmessage.SOAResource{NS: h.Name, MBox: h.Name, MinTTL: tc.minimum}}}
					}
				}
				rec, err := parseResponse(packReply(t, m), req)
				if err != nil {
					t.Fatal("valid response rejected")
				}
				ips, ttl, err := rec.getIPs()
				if !errors.Is(err, tc.wantErr) || (len(ips) > 0) != tc.answer || ttl != int64(tc.want/time.Second) {
					t.Fatal("wrong result, lifetime or response code")
				}
				c := testCache(t, true, 0)
				c.updateRecord(req, rec)
				if (c.findRecords(testDomain) != nil) != (tc.want > 0) {
					t.Fatal("wrong cache admission")
				}
			})
		})
	}
}

func TestResponseIntegrity(t *testing.T) {
	req := testRequest(t)
	for _, tc := range []struct {
		name string
		edit func(*dnsmessage.Message)
	}{
		{"query", func(m *dnsmessage.Message) { m.Response = false }},
		{"operation", func(m *dnsmessage.Message) { m.OpCode++ }},
		{"ID", func(m *dnsmessage.Message) { m.ID++ }},
		{"name", func(m *dnsmessage.Message) { m.Questions[0].Name = dnsmessage.MustNewName("other.test.") }},
		{"class", func(m *dnsmessage.Message) { m.Questions[0].Class++ }},
		{"family", func(m *dnsmessage.Message) { m.Questions[0].Type = dnsmessage.TypeAAAA }},
		{"absent question", func(m *dnsmessage.Message) { m.Questions = nil }},
		{"duplicate question", func(m *dnsmessage.Message) { m.Questions = append(m.Questions, m.Questions[0]) }},
		{"truncated", func(m *dnsmessage.Message) { m.Truncated = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := testReply(req)
			tc.edit(&m)
			if rec, err := parseResponse(packReply(t, m), req); err == nil || rec != nil {
				t.Fatal("invalid response accepted")
			}
		})
	}
	m := testReply(req)
	m.Questions[0].Name = dnsmessage.MustNewName("CACHE.test.")
	sibling := m.Answers[0]
	sibling.Body = &dnsmessage.AAAAResource{}
	m.Answers = append(m.Answers, sibling)
	b := packReply(t, m)
	rec, err := parseResponse(b, req)
	if err != nil || len(rec.IP) != 1 {
		t.Fatal("name case or family filtering failed")
	}
	if rec, err := parseResponse(b[:len(b)-1], req); err == nil || rec != nil {
		t.Fatal("partial answer accepted")
	}
}

func TestResponseTTLFiltering(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		req := testRequest(t)
		m := testReply(req)
		a := m.Answers[0]
		h := a.Header
		h.TTL = 0
		otherFamily := dnsmessage.Resource{Header: h, Body: &dnsmessage.AAAAResource{}}
		otherClass := dnsmessage.Resource{Header: h, Body: a.Body}
		otherClass.Header.Class++
		h.TTL = 5
		alias := dnsmessage.Resource{Header: h, Body: &dnsmessage.CNAMEResource{CNAME: dnsmessage.MustNewName("target.test.")}}
		target := a
		target.Header.Name = dnsmessage.MustNewName("target.test.")
		m.Authorities = []dnsmessage.Resource{{Header: a.Header, Body: &dnsmessage.SOAResource{NS: h.Name, MBox: h.Name, MinTTL: 10}}}
		for _, tc := range []struct {
			name    string
			answers []dnsmessage.Resource
			wantTTL int64
			wantErr error
		}{
			{"A", []dnsmessage.Resource{a, otherFamily, otherClass}, 60, nil},
			{"NODATA", []dnsmessage.Resource{otherFamily, otherClass}, 10, dns.ErrEmptyResponse},
			{"alias", []dnsmessage.Resource{alias, target, otherFamily}, 5, nil},
		} {
			m.Answers = tc.answers
			rec, err := parseResponse(packReply(t, m), req)
			if err != nil {
				t.Fatal(err)
			}
			if _, ttl, err := rec.getIPs(); ttl != tc.wantTTL || !errors.Is(err, tc.wantErr) {
				t.Errorf("%s: got TTL %d, error %v; want %d, %v", tc.name, ttl, err, tc.wantTTL, tc.wantErr)
			}
		}
	})
}
