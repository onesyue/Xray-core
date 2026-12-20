package stats

import (
	"reflect"
	"strings"
)

// CounterDescriptor omits the counter name and its identifying tag or email.
// Scope and Direction are empty for unrecognized traffic counters.
type CounterDescriptor struct {
	Scope     string
	Direction string
	Value     int64
}

// SnapshotCounter reads an existing counter without registering or resetting
// it. It samples the instance returned by one lookup, even if another goroutine
// replaces the registration. The boolean is false if the counter is absent.
func SnapshotCounter(m Manager, name string) (CounterDescriptor, bool) {
	if v := reflect.ValueOf(m); m == nil || v.Kind() == reflect.Pointer && v.IsNil() {
		return CounterDescriptor{}, false
	}
	c := m.GetCounter(name)
	if v := reflect.ValueOf(c); c == nil || v.Kind() == reflect.Pointer && v.IsNil() {
		return CounterDescriptor{}, false
	}
	d := describeCounter(name)
	d.Value = c.Value()
	return d, true
}

func describeCounter(name string) CounterDescriptor {
	scope, rest, _ := strings.Cut(name, ">>>")
	identity, metric, ok := strings.Cut(rest, ">>>")
	if !ok || identity == "" {
		return CounterDescriptor{}
	}

	// Return literals so even a short substring cannot retain the original name.
	var d CounterDescriptor
	switch scope {
	case "inbound":
		d.Scope = "inbound"
	case "outbound":
		d.Scope = "outbound"
	case "user":
		d.Scope = "user"
	default:
		return CounterDescriptor{}
	}
	switch metric {
	case "traffic>>>uplink":
		d.Direction = "uplink"
	case "traffic>>>downlink":
		d.Direction = "downlink"
	default:
		return CounterDescriptor{}
	}
	return d
}
