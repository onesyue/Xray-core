package outbound

import (
	"context"
	"reflect"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/transport/internet/stat"
)

// HandlerSummary describes an outbound without retaining its tag or settings.
// Capabilities refer to the handler itself, independently of its manager.
type HandlerSummary struct {
	Present   bool
	HasTag    bool
	CanDial   bool
	CanSelect bool
}

// SummarizeHandler only calls Tag. A nil or typed-nil handler has a zero
// summary. An untagged handler is still present.
func SummarizeHandler(h Handler) HandlerSummary {
	switch v := reflect.ValueOf(h); v.Kind() {
	case reflect.Invalid:
		return HandlerSummary{}
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
		if v.IsNil() {
			return HandlerSummary{}
		}
	}
	_, canDial := h.(interface {
		Dial(context.Context, net.Destination) (stat.Connection, error)
	})
	_, canSelect := h.(HandlerSelector)
	return HandlerSummary{Present: true, HasTag: h.Tag() != "", CanDial: canDial, CanSelect: canSelect}
}
