package inbound

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/uuid"
	"github.com/xtls/xray-core/proxy/vmess"
	"github.com/xtls/xray-core/proxy/vmess/encoding"
)

type finalRead struct {
	data string
	err  error
	read bool
}

func (r *finalRead) ReadMultiBuffer() (buf.MultiBuffer, error) {
	if r.read {
		return nil, io.ErrClosedPipe
	}
	r.read = true
	if r.data == "" {
		return nil, r.err
	}
	return buf.MultiBuffer{buf.FromBytes([]byte(r.data))}, r.err
}

func TestTransferResponseFinalRead(t *testing.T) {
	for _, tc := range []struct {
		data    string
		err     error
		omitEnd bool
	}{
		{"", io.EOF, false},
		{"last", io.EOF, false},
		{"last", io.EOF, true},
		{"", io.ErrUnexpectedEOF, false},
	} {
		account := &vmess.MemoryAccount{ID: protocol.NewID(uuid.UUID{}), NoTerminationSignal: tc.omitEnd}
		user := &protocol.MemoryUser{Account: account}
		request := &protocol.RequestHeader{
			Command: protocol.RequestCommandTCP, User: user, Address: net.DomainAddress("example.invalid"), Port: 80,
			Option: protocol.RequestOptionChunkStream, Security: protocol.SecurityType_AES128_GCM,
		}
		v := vmess.NewTimedUserValidator()
		if v.Add(user) != nil {
			t.Fatal("cannot set up user")
		}
		history := encoding.NewSessionHistory()
		server := encoding.NewServerSession(v, history)
		client := encoding.NewClientSession(context.Background(), 0)
		var wire bytes.Buffer
		if client.EncodeRequestHeader(request, &wire) != nil {
			t.Fatal("request failed")
		}
		decoded, err := server.DecodeRequestHeader(&wire, false)
		history.Close()
		if err != nil {
			t.Fatal("header rejected")
		}
		output := buf.NewBufferedWriter(buf.NewWriter(&wire))
		err = transferResponse(nil, server, decoded, &protocol.ResponseHeader{}, &finalRead{data: tc.data, err: tc.err}, output)
		if tc.err != io.EOF {
			output.Flush()
			if err != tc.err {
				t.Fatal("read error lost")
			}
			continue
		}
		if err != nil {
			t.Fatal("clean EOF failed")
		}
		if _, err := client.DecodeResponseHeader(&wire); err != nil {
			t.Fatal("missing response header")
		}
		const overhead = 2 + 16 // chunk length and tag
		want := 0
		if tc.data != "" {
			want += overhead + len(tc.data)
		}
		if !tc.omitEnd {
			want += overhead
		}
		if wire.Len() != want {
			t.Fatal("incorrect number of chunks")
		}
		body, err := client.DecodeResponseBody(request, &wire)
		if err != nil {
			t.Fatal("cannot decode body")
		}
		var got bytes.Buffer
		if err := buf.Copy(body, buf.NewWriter(&got)); err != nil || got.String() != tc.data {
			t.Fatal("final payload lost")
		}
	}
}
