package proxyman

// Lifecycle is the state of the manager or server, not a health check of
// individual handlers.
type Lifecycle uint8

const (
	Pending Lifecycle = iota
	Starting
	Running
	Closing
	Closed
	Failed
)

// Registration describes a single tag without retaining its value.
type Registration uint8

const (
	Unknown Registration = iota
	MissingTag
	Available
	Duplicate
	Retired
	Registered
	NotRequired
)

// HandlerSnapshot is returned only on demand. Tagged and Untagged count
// registrations, including those waiting for Start. Retired counts separate
// reservations held while draining. Tag describes a proposed registration.
type HandlerSnapshot struct {
	State                     Lifecycle
	Tagged, Untagged, Retired int
	Tag                       Registration
}
