package reflect

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"

	cnet "github.com/xtls/xray-core/common/net"
	cserial "github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/infra/conf"
)

// Marshal errors classify failures without embedding input values.
var (
	ErrNilInput            = errors.New("nil marshal input")
	ErrUnsupportedType     = errors.New("unsupported marshal type")
	ErrInvalidTypedMessage = errors.New("invalid typed message")
	ErrInvalidValue        = errors.New("invalid marshal value")
	ErrCyclicValue         = errors.New("cyclic marshal value")
	ErrJSONEncoding        = errors.New("JSON encoding failed")
)

// MarshalToJson preserves the original best-effort handling of nested fields.
func MarshalToJson(v interface{}, insertTypeInfo bool) (string, bool) {
	m := marshaler{insertTypeInfo: insertTypeInfo}
	s, err := m.marshal(v)
	return s, err == nil
}

// MarshalToJsonWithError also reports nested unsupported values and undecodable
// TypedMessages that MarshalToJson would omit or render as null.
func MarshalToJsonWithError(v interface{}, insertTypeInfo bool) (string, error) {
	m := marshaler{insertTypeInfo: insertTypeInfo, strict: true}
	return m.marshal(v)
}

type visit struct {
	typ reflect.Type
	ptr uintptr
	len int
}

type marshaler struct {
	insertTypeInfo bool
	strict         bool
	path           map[visit]bool
	err            error
}

func (m *marshaler) marshal(v interface{}) (string, error) {
	value := m.marshalInterface(v)
	if m.err != nil {
		return "", m.err
	}
	if value == nil {
		return "", ErrNilInput
	}
	b, err := JSONMarshalWithoutEscape(value)
	if err != nil {
		switch err.(type) {
		case *json.UnsupportedTypeError:
			return "", ErrUnsupportedType
		case *json.UnsupportedValueError:
			return "", ErrInvalidValue
		}
		return "", ErrJSONEncoding
	}
	return string(b), nil
}

func JSONMarshalWithoutEscape(t interface{}) ([]byte, error) {
	buffer := &bytes.Buffer{}
	encoder := json.NewEncoder(buffer)
	encoder.SetIndent("", "    ")
	encoder.SetEscapeHTML(false)
	err := encoder.Encode(t)
	return buffer.Bytes(), err
}

func (m *marshaler) marshalTypedMessage(v *cserial.TypedMessage) interface{} {
	if v == nil {
		return nil
	}
	tmsg, err := v.GetInstance()
	if err != nil {
		if m.strict {
			m.err = ErrInvalidTypedMessage
		}
		return nil
	}
	r := m.marshalInterface(tmsg)
	if msg, ok := r.(map[string]interface{}); ok && m.insertTypeInfo {
		msg["_TypedMessage_"] = v.Type
	}
	return r
}

func (m *marshaler) marshalSlice(v reflect.Value) interface{} {
	r := make([]interface{}, 0)
	for i := 0; i < v.Len(); i++ {
		rv := v.Index(i)
		if rv.CanInterface() {
			value := rv.Interface()
			r = append(r, m.marshalInterface(value))
		}
	}
	return r
}

func isNullValue(f reflect.StructField, rv reflect.Value) bool {
	switch rv.Kind() {
	case reflect.Struct:
		return false
	case reflect.String:
		if rv.Len() == 0 {
			return true
		}
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Ptr, reflect.Slice, reflect.UnsafePointer:
		if rv.IsNil() {
			return true
		}
	}
	return strings.Contains(f.Tag.Get("json"), "omitempty") && rv.IsZero()
}

func toJsonName(f reflect.StructField) string {
	if tags := f.Tag.Get("protobuf"); len(tags) > 0 {
		for _, tag := range strings.Split(tags, ",") {
			if before, after, ok := strings.Cut(tag, "="); ok && before == "json" {
				return after
			}
		}
	}
	if tag := f.Tag.Get("json"); len(tag) > 0 {
		if before, _, ok := strings.Cut(tag, ","); ok {
			return before
		} else {
			return tag
		}
	}
	return f.Name
}

func (m *marshaler) marshalStruct(v reflect.Value) interface{} {
	r := make(map[string]interface{})
	t := v.Type()
	for i := 0; i < v.NumField(); i++ {
		rv := v.Field(i)
		if rv.CanInterface() {
			ft := t.Field(i)
			if !isNullValue(ft, rv) {
				name := toJsonName(ft)
				value := rv.Interface()
				tv := m.marshalInterface(value)
				r[name] = tv
			}
		}
	}
	return r
}

func (m *marshaler) marshalMap(v reflect.Value) interface{} {
	// policy.level is map[uint32] *struct
	kt := v.Type().Key()
	vt := reflect.TypeOf((*interface{})(nil))
	mt := reflect.MapOf(kt, vt)
	r := reflect.MakeMap(mt)
	iter := v.MapRange()
	for iter.Next() {
		rv := iter.Value()
		if rv.CanInterface() {
			iv := rv.Interface()
			tv := m.marshalInterface(iv)
			if tv != nil {
				r.SetMapIndex(iter.Key(), reflect.ValueOf(&tv))
			}
		}
	}
	return r.Interface()
}

func marshalIString(v interface{}) (r string, ok bool) {
	defer func() {
		if err := recover(); err != nil {
			r = ""
			ok = false
		}
	}()
	if iStringFn, ok := v.(interface{ String() string }); ok {
		return iStringFn.String(), true
	}
	return "", false
}

func (m *marshaler) serializePortList(portList *cnet.PortList) interface{} {
	n := len(portList.Range)
	r := make([]string, 0, n)
	for _, pr := range portList.Range {
		if pr == nil {
			m.err = ErrInvalidValue
			return nil
		}
		if pr.From == pr.To {
			if n == 1 {
				return pr.From
			}
			r = append(r, pr.FromPort().String())
		} else {
			r = append(r, fmt.Sprintf("%d-%d", pr.From, pr.To))
		}
	}
	return strings.Join(r, ",")
}

func (m *marshaler) marshalKnownType(v interface{}) (interface{}, bool) {
	switch ty := v.(type) {
	case cserial.TypedMessage:
		return m.marshalTypedMessage(&ty), true
	case *cserial.TypedMessage:
		return m.marshalTypedMessage(ty), true
	case map[string]json.RawMessage:
		return ty, true
	case []json.RawMessage:
		return ty, true
	case *json.RawMessage, json.RawMessage:
		return ty, true
	case *cnet.IPOrDomain:
		switch addr := ty.Address.(type) {
		case *cnet.IPOrDomain_Domain:
			if addr != nil {
				return addr.Domain, true
			}
		case *cnet.IPOrDomain_Ip:
			if addr != nil && (len(addr.Ip) == 4 || len(addr.Ip) == 16) {
				return ty.AsAddress().String(), true
			}
		}
		m.err = ErrInvalidValue
		return nil, true
	case *cnet.PortList:
		return m.serializePortList(ty), true
	case *conf.PortList:
		return m.serializePortList(ty.Build()), true
	case conf.Int32Range:
		i32rng := v.(conf.Int32Range)
		if i32rng.Left == i32rng.Right {
			return i32rng.Left, true
		}
		return i32rng.String(), true
	case cnet.Address:
		if addr := v.(cnet.Address); addr != nil {
			return addr.String(), true
		}
		return nil, false
	default:
		return nil, false
	}
}

func isValueKind(kind reflect.Kind) bool {
	switch kind {
	case reflect.Bool,
		reflect.Int,
		reflect.Int8,
		reflect.Int16,
		reflect.Int32,
		reflect.Int64,
		reflect.Uint,
		reflect.Uint8,
		reflect.Uint16,
		reflect.Uint32,
		reflect.Uint64,
		reflect.Uintptr,
		reflect.Float32,
		reflect.Float64,
		reflect.Complex64,
		reflect.Complex128,
		reflect.String:
		return true
	default:
		return false
	}
}

func (m *marshaler) marshalInterface(v interface{}) interface{} {
	if m.err != nil || v == nil {
		return nil
	}
	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.Ptr && rv.IsNil() {
		// The JSON encoder accepts a nil *RawMessage as JSON null.
		if _, ok := v.(*json.RawMessage); ok {
			return v
		}
		return nil
	}
	if r, ok := m.marshalKnownType(v); ok {
		return r
	}

	// Only track the active path. Siblings may share the same underlying
	// object, and slices with the same start may have different lengths.
	if rv.Kind() == reflect.Ptr || rv.Kind() == reflect.Map || rv.Kind() == reflect.Slice {
		key := visit{typ: rv.Type(), ptr: rv.Pointer()}
		if rv.Kind() == reflect.Slice {
			key.len = rv.Len()
		}
		if m.path[key] {
			m.err = ErrCyclicValue
			return nil
		}
		if m.path == nil {
			m.path = make(map[visit]bool)
		}
		m.path[key] = true
		defer delete(m.path, key)
	}
	if rv.Kind() == reflect.Ptr {
		rv = rv.Elem()
	}
	k := rv.Kind()

	if ty := rv.Type().Name(); isValueKind(k) {
		if k.String() != ty {
			if s, ok := marshalIString(v); ok {
				return s
			}
		}
		return v
	}

	switch k {
	case reflect.Struct:
		return m.marshalStruct(rv)
	case reflect.Slice, reflect.Array:
		return m.marshalSlice(rv)
	case reflect.Map:
		return m.marshalMap(rv)
	}

	if str, ok := marshalIString(v); ok {
		return str
	}
	if m.strict {
		m.err = ErrUnsupportedType
	}
	return nil
}
