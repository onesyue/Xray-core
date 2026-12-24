package serial_test

import (
	"bytes"
	"testing"

	. "github.com/xtls/xray-core/common/serial"
	"google.golang.org/protobuf/types/dynamicpb"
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

func TestInvalidTypedMessage(t *testing.T) {
	var missing *TypedMessage
	if ToTypedMessage(missing) != nil {
		t.Error("有类型的空指针不应编码为空消息")
	}
	if ToTypedMessage(&TypedMessage{Type: "\xff"}) != nil {
		t.Error("编码失败时不应返回部分载荷")
	}
	if msg, err := missing.GetInstance(); msg != nil || err == nil {
		t.Error("空消息应返回错误")
	}
	if GetMessageType(nil) != "" {
		t.Error("空消息不应包含类型名")
	}
	var dynamic *dynamicpb.Message
	if GetMessageType(dynamic) != "" || ToTypedMessage(dynamic) != nil {
		t.Error("动态消息的空指针不应被解引用")
	}
}

func TestTypedMessageRoundTrip(t *testing.T) {
	msg := &TypedMessage{Type: "a", Value: []byte{0, 0xff}}
	envelope := ToTypedMessage(msg)
	if envelope == nil || envelope.Type != "xray.common.serial.TypedMessage" ||
		!bytes.Equal(envelope.Value, []byte{0x0a, 1, 'a', 0x12, 2, 0, 0xff}) {
		t.Fatal("有效消息的编码发生变化")
	}
	got, err := envelope.GetInstance()
	decoded, ok := got.(*TypedMessage)
	if err != nil || !ok || decoded.Type != msg.Type || !bytes.Equal(decoded.Value, msg.Value) {
		t.Fatal("消息往返编解码失败")
	}
}

func TestSummarizeTypedMessage(t *testing.T) {
	registered := GetMessageType(&TypedMessage{})
	valid := ToTypedMessage(&TypedMessage{Type: "example.Secret", Value: []byte("测试口令")})
	for _, tc := range []struct {
		name string
		msg  *TypedMessage
		want TypedMessageSummary
	}{
		{"空指针", nil, TypedMessageSummary{}},
		{"空类型名", &TypedMessage{}, TypedMessageSummary{Present: true}},
		{"畸形类型名", &TypedMessage{Type: "token=测试口令"}, TypedMessageSummary{Present: true}},
		{"未注册类型", &TypedMessage{Type: "example.Secret"}, TypedMessageSummary{Present: true, ValidTypeName: true}},
		{"字段号为零", &TypedMessage{Type: registered, Value: []byte{0}}, TypedMessageSummary{Present: true, ValueBytes: 1, ValidTypeName: true, Registered: true}},
		{"字符串编码无效", &TypedMessage{Type: registered, Value: []byte{0x0a, 1, 0xff}}, TypedMessageSummary{Present: true, ValueBytes: 3, ValidTypeName: true, Registered: true}},
		{"有效字段后截断", &TypedMessage{Type: registered, Value: []byte{0x0a, 1, 'a', 0x12, 2, 1}}, TypedMessageSummary{Present: true, ValueBytes: 6, ValidTypeName: true, Registered: true}},
		{"截断字段", &TypedMessage{Type: registered, Value: []byte{0x12, 2, 1}}, TypedMessageSummary{Present: true, ValueBytes: 3, ValidTypeName: true, Registered: true}},
		{"长度溢出", &TypedMessage{Type: registered, Value: []byte{0x12, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 2}}, TypedMessageSummary{Present: true, ValueBytes: 11, ValidTypeName: true, Registered: true}},
		{"有效空载荷", &TypedMessage{Type: registered}, TypedMessageSummary{Present: true, ValidTypeName: true, Registered: true, Decodable: true}},
		{"敏感内容", valid, TypedMessageSummary{Present: true, ValueBytes: len(valid.Value), ValidTypeName: true, Registered: true, Decodable: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			name, data := tc.msg.GetType(), bytes.Clone(tc.msg.GetValue())
			got := SummarizeTypedMessage(tc.msg)
			if got != tc.want {
				t.Fatalf("摘要不符，得到 %+v", got)
			}
			if msg, err := tc.msg.GetInstance(); (err == nil) != got.Decodable || (msg != nil) != got.Decodable {
				t.Fatal("摘要与实际解码结果不一致")
			}
			if name != tc.msg.GetType() || !bytes.Equal(data, tc.msg.GetValue()) {
				t.Fatal("诊断和解码不应改写输入")
			}
		})
	}
}
