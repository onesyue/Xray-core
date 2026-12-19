package encoding

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func TestUnsupportedResponseCommands(t *testing.T) {
	var out bytes.Buffer
	for _, cmd := range []any{nil, struct{}{}} {
		if err := MarshalCommand(cmd, &out); err != ErrUnknownCommand || out.Len() != 0 {
			t.Fatalf("marshal %T wrote %d bytes, err = %v", cmd, out.Len(), err)
		}
	}

	data := []byte{0, 0, 0, 0, 1}
	binary.BigEndian.PutUint32(data, Authenticate(data[4:]))
	for _, tc := range []struct {
		name string
		data []byte
		want error
	}{
		{"short", data[:4], ErrInsufficientLength},
		{"invalid auth", make([]byte, 5), ErrInvalidAuth},
		{"unknown command", data, ErrUnknownCommand},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if cmd, err := UnmarshalCommand(1, tc.data); cmd != nil || err != tc.want {
				t.Fatalf("got (%v, %v), want (nil, %v)", cmd, err, tc.want)
			}
		})
	}
}
