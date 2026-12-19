package ctx

import (
	"context"
	"testing"
)

func TestIDFromContext(t *testing.T) {
	parent := context.Background()
	for _, tt := range []struct {
		name string
		ctx  context.Context
		want ID
	}{
		{"nil", nil, 0},
		{"missing", parent, 0},
		{"wrong type", context.WithValue(parent, idSessionKey, uint32(42)), 0},
		{"present", ContextWithID(parent, 42), 42},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := IDFromContext(tt.ctx); got != tt.want {
				t.Fatalf("IDFromContext = %d, want %d", got, tt.want)
			}
		})
	}
}
