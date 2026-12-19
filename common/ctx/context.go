package ctx

import "context"

type SessionKey int

// ID of a session.
type ID uint32

const (
	idSessionKey SessionKey = 0
)

// ContextWithID returns a new context with the given ID.
func ContextWithID(ctx context.Context, id ID) context.Context {
	return context.WithValue(ctx, idSessionKey, id)
}

// IDFromContext returns the session ID, or 0 for a nil context or missing ID.
func IDFromContext(ctx context.Context) ID {
	if ctx == nil {
		return 0
	}
	if id, ok := ctx.Value(idSessionKey).(ID); ok {
		return id
	}
	return 0
}
