package inbound

import "reflect"

// HandlerSummary describes an inbound without retaining its tag or settings.
type HandlerSummary struct {
	Present          bool
	HasTag           bool
	CanStopAccepting bool
}

// SummarizeHandler only calls Tag. A nil or typed-nil handler has a zero
// summary. An untagged handler is still present and may support draining.
func SummarizeHandler(h Handler) HandlerSummary {
	switch v := reflect.ValueOf(h); v.Kind() {
	case reflect.Invalid:
		return HandlerSummary{}
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
		if v.IsNil() {
			return HandlerSummary{}
		}
	}
	_, canStop := h.(DrainingHandler)
	return HandlerSummary{Present: true, HasTag: h.Tag() != "", CanStopAccepting: canStop}
}
