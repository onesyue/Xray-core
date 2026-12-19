package serial

import (
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// ToTypedMessage converts a proto Message into TypedMessage.
func ToTypedMessage(message proto.Message) *TypedMessage {
	if message == nil {
		return nil
	}
	settings, _ := proto.Marshal(message)
	return &TypedMessage{
		Type:  GetMessageType(message),
		Value: settings,
	}
}

// GetMessageType returns the name of this proto Message.
func GetMessageType(message proto.Message) string {
	if message == nil {
		return ""
	}
	return string(message.ProtoReflect().Descriptor().FullName())
}

// TypedMessageStatus describes the envelope and its type registration only.
type TypedMessageStatus string

const (
	TypedMessageNil          TypedMessageStatus = "nil"
	TypedMessageMissingType  TypedMessageStatus = "missing_type"
	TypedMessageInvalidType  TypedMessageStatus = "invalid_type"
	TypedMessageUnregistered TypedMessageStatus = "unregistered"
	TypedMessageRegistered   TypedMessageStatus = "registered"
)

// TypedMessageInfo contains no reference to the serialized payload.
type TypedMessageInfo struct {
	Type      string
	ValueSize int
	Status    TypedMessageStatus
}

// Inspect checks the envelope without instantiating a message or decoding its
// payload. A registered type may have a valid zero-length payload.
func (v *TypedMessage) Inspect() TypedMessageInfo {
	info := TypedMessageInfo{Type: v.GetType(), ValueSize: len(v.GetValue())}
	name := protoreflect.FullName(info.Type)
	switch {
	case v == nil:
		info.Status = TypedMessageNil
	case name == "":
		info.Status = TypedMessageMissingType
	case !name.IsValid():
		info.Status = TypedMessageInvalidType
	default:
		if _, err := protoregistry.GlobalTypes.FindMessageByName(name); err != nil {
			info.Status = TypedMessageUnregistered
		} else {
			info.Status = TypedMessageRegistered
		}
	}
	return info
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
	instance, err := GetInstance(v.GetType())
	if err != nil {
		return nil, err
	}
	protoMessage := instance.(proto.Message)
	if err := proto.Unmarshal(v.GetValue(), protoMessage); err != nil {
		return nil, err
	}
	return protoMessage, nil
}
