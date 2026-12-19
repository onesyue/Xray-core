package serial

import (
	"errors"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// ToTypedMessage returns nil for absent messages and failed encodings.
func ToTypedMessage(message proto.Message) *TypedMessage {
	name := GetMessageType(message)
	if name == "" {
		return nil
	}
	settings, err := proto.Marshal(message)
	if err != nil {
		return nil
	}
	return &TypedMessage{
		Type:  name,
		Value: settings,
	}
}

// GetMessageType returns the name of this proto Message.
func GetMessageType(message proto.Message) string {
	if isNilPointer(message) {
		return ""
	}
	m := message.ProtoReflect()
	if !m.IsValid() {
		return ""
	}
	return string(m.Descriptor().FullName())
}

// GetInstance creates a new instance of the message with messageType.
func GetInstance(messageType string) (interface{}, error) {
	messageTypeDescriptor := protoreflect.FullName(messageType)
	mType, err := protoregistry.GlobalTypes.FindMessageByName(messageTypeDescriptor)
	if err != nil {
		return nil, err
	}
	return mType.New().Interface(), nil
}

// GetInstance converts current TypedMessage into a proto Message.
func (v *TypedMessage) GetInstance() (proto.Message, error) {
	if v == nil {
		return nil, errors.New("类型化消息为空")
	}
	instance, err := GetInstance(v.Type)
	if err != nil {
		return nil, err
	}
	protoMessage := instance.(proto.Message)
	if err := proto.Unmarshal(v.Value, protoMessage); err != nil {
		return nil, err
	}
	return protoMessage, nil
}

// TypedMessageSummary deliberately omits the supplied name, encoded bytes,
// decoded fields and decoder errors. Even a well-formed name may be sensitive.
type TypedMessageSummary struct {
	Present       bool
	ValueBytes    int
	ValidTypeName bool
	Registered    bool
	Decodable     bool
}

// SummarizeTypedMessage checks decoding against a fresh registered instance.
func SummarizeTypedMessage(v *TypedMessage) TypedMessageSummary {
	if v == nil {
		return TypedMessageSummary{}
	}
	s := TypedMessageSummary{
		Present:       true,
		ValueBytes:    len(v.Value),
		ValidTypeName: protoreflect.FullName(v.Type).IsValid(),
	}
	if !s.ValidTypeName {
		return s
	}
	instance, err := GetInstance(v.Type)
	if err != nil {
		return s
	}
	s.Registered = true
	s.Decodable = proto.Unmarshal(v.Value, instance.(proto.Message)) == nil
	return s
}
