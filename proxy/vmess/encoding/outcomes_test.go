package encoding_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"testing"

	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/uuid"
	"github.com/xtls/xray-core/proxy/vmess"
	"github.com/xtls/xray-core/proxy/vmess/encoding"
)

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestHeaderDiagnostics(t *testing.T) {
	ctx, snapshot := vmess.WithDiagnostics(context.Background())
	v := vmess.NewTimedUserValidator()
	history := encoding.NewSessionHistory()
	defer history.Close()
	server := encoding.NewServerSession(v, history)
	if _, err := server.DecodeRequestHeader(bytes.NewReader(nil), false); err == nil || snapshot() != (vmess.DiagnosticSnapshot{}) {
		t.Fatal("unobserved decode changed diagnostics")
	}
	for _, n := range []int{15, 16} {
		if _, err := server.DecodeRequestHeaderContext(ctx, bytes.NewReader(make([]byte, n)), false); err == nil {
			t.Fatal("accepted invalid request")
		}
	}
	first := snapshot()
	if first != (vmess.DiagnosticSnapshot{AuthRejected: 1, HeadersRejected: 2}) {
		t.Fatal("short header must not count as an identity check")
	}

	user := &protocol.MemoryUser{Account: &vmess.MemoryAccount{ID: protocol.NewID(uuid.UUID{})}}
	if err := v.Add(user); err != nil {
		t.Fatal("cannot set up user")
	}
	req := &protocol.RequestHeader{User: user, Command: protocol.RequestCommandMux, Security: protocol.SecurityType_AES128_GCM}
	client := encoding.NewClientSession(ctx, 0)
	if err := client.EncodeRequestHeader(req, failingWriter{}); err != io.ErrClosedPipe {
		t.Fatal("request write error lost")
	}
	var wire bytes.Buffer
	if err := client.EncodeRequestHeader(req, &wire); err != nil {
		t.Fatal("encode failed")
	}
	if _, err := server.DecodeRequestHeaderContext(ctx, &wire, false); err != nil {
		t.Fatal("decode failed")
	}
	first.AuthAccepted = 99
	if snapshot() != (vmess.DiagnosticSnapshot{AuthAccepted: 1, AuthRejected: 1, HeadersAccepted: 1, HeadersRejected: 2}) {
		t.Fatal("unexpected counts or mutable snapshot")
	}
}

func TestUnsupportedCommandBoundaries(t *testing.T) {
	var wire bytes.Buffer
	for _, cmd := range []any{nil, struct{}{}} {
		if encoding.MarshalCommand(cmd, &wire) != encoding.ErrUnknownCommand || wire.Len() != 0 {
			t.Fatal("unsupported command written")
		}
	}
	data := make([]byte, 5)
	if _, err := encoding.UnmarshalCommand(1, data[:4]); err != encoding.ErrInsufficientLength {
		t.Fatal("short command")
	}
	if _, err := encoding.UnmarshalCommand(1, data); err != encoding.ErrInvalidAuth {
		t.Fatal("bad checksum")
	}
	binary.BigEndian.PutUint32(data, encoding.Authenticate(data[4:]))
	if _, err := encoding.UnmarshalCommand(1, data); err != encoding.ErrUnknownCommand {
		t.Fatal("unknown command")
	}
}
