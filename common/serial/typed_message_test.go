package serial_test

import (
	"bytes"
	"errors"
	"testing"

	. "github.com/xtls/xray-core/common/serial"
	"google.golang.org/protobuf/reflect/protoregistry"
)

func TestGetInstance(t *testing.T) {
	p, err := GetInstance("")
	if p != nil {
		t.Error("expected nil instance, but got ", p)
	}
	if err == nil {
		t.Error("expect non-nil error, but got nil")
	}
}

func TestConvertingNilMessage(t *testing.T) {
	x := ToTypedMessage(nil)
	if x != nil {
		t.Error("expect nil, but actually not")
	}
}

func TestTypedMessageBoundaries(t *testing.T) {
	for _, msg := range []*TypedMessage{nil, {}, {Value: []byte{1}}} {
		if got, err := msg.GetInstance(); got != nil || !errors.Is(err, protoregistry.NotFound) {
			t.Fatalf("missing type returned %v, %v", got, err)
		}
	}
	if GetMessageType(nil) != "" {
		t.Fatal("nil message has a type")
	}

	// A typed nil still identifies the default instance of a generated message.
	for _, msg := range []*TypedMessage{nil, {}} {
		envelope := ToTypedMessage(msg)
		if envelope.GetType() != "xray.common.serial.TypedMessage" || len(envelope.GetValue()) != 0 {
			t.Fatal("lost the default message type or payload")
		}
		if got, err := envelope.GetInstance(); err != nil || got == nil {
			t.Fatalf("empty payload returned %v, %v", got, err)
		}
	}
}

func TestInspectTypedMessage(t *testing.T) {
	const name = "xray.common.serial.TypedMessage"
	for _, tc := range []struct {
		message *TypedMessage
		status  TypedMessageStatus
	}{
		{nil, TypedMessageNil},
		{&TypedMessage{}, TypedMessageMissingType},
		{&TypedMessage{Type: "bad..type"}, TypedMessageInvalidType},
		{&TypedMessage{Type: "unknown.Message"}, TypedMessageUnregistered},
		{&TypedMessage{Type: name}, TypedMessageRegistered},
		{&TypedMessage{Type: name, Value: []byte{0xff}}, TypedMessageRegistered},
	} {
		msg := tc.message
		before := bytes.Clone(msg.GetValue())
		want := TypedMessageInfo{Type: msg.GetType(), ValueSize: len(before), Status: tc.status}
		if got := msg.Inspect(); got != want {
			t.Errorf("Inspect() = %+v, want %+v", got, want)
		}
		if msg.GetType() != want.Type || !bytes.Equal(msg.GetValue(), before) {
			t.Fatal("inspection modified the envelope")
		}
		if len(before) != 0 {
			if got, err := msg.GetInstance(); err == nil || got != nil {
				t.Fatal("accepted a malformed wire payload")
			}
		}
	}
}
