// Package handlers provides checks shared by the inbound and outbound managers.
package handlers

import (
	"reflect"

	"github.com/xtls/xray-core/app/proxyman"
)

// IsNil also catches typed nil handlers before calling their methods.
func IsNil(handler any) bool {
	v := reflect.ValueOf(handler)
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
		return v.IsNil()
	default:
		return false
	}
}

// Snapshot reads only registry metadata. The caller holds the registry lock.
func Snapshot[H any](state proxyman.Lifecycle, tag string, active, retired map[string]H, untagged []H) proxyman.HandlerSnapshot {
	s := proxyman.HandlerSnapshot{
		State: state, Tagged: len(active), Untagged: len(untagged), Retired: len(retired),
		Tag: proxyman.Available,
	}
	if tag == "" {
		s.Tag = proxyman.MissingTag
	} else if _, ok := active[tag]; ok {
		s.Tag = proxyman.Duplicate
	} else if _, ok := retired[tag]; ok {
		s.Tag = proxyman.Retired
	}
	return s
}
