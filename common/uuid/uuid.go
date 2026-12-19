package uuid // import "github.com/xtls/xray-core/common/uuid"

import (
	"bytes"
	"crypto/rand"
	"crypto/sha1"
	"encoding/hex"
	"errors"

	"github.com/xtls/xray-core/common"
)

// Parse errors never include the supplied identifier or name.
var (
	ErrInvalidLength = errors.New("UUID 长度无效")
	ErrInvalidFormat = errors.New("UUID 分组格式无效")
	ErrInvalidHex    = errors.New("UUID 包含非十六进制字符")
)

var byteGroups = []int{8, 4, 4, 4, 12}

type UUID [16]byte

// String returns the string representation of this UUID.
func (u *UUID) String() string {
	bytes := u.Bytes()
	result := hex.EncodeToString(bytes[0 : byteGroups[0]/2])
	start := byteGroups[0] / 2
	for i := 1; i < len(byteGroups); i++ {
		nBytes := byteGroups[i] / 2
		result += "-"
		result += hex.EncodeToString(bytes[start : start+nBytes])
		start += nBytes
	}
	return result
}

// Bytes returns the bytes representation of this UUID.
func (u *UUID) Bytes() []byte {
	return u[:]
}

// Equals returns true if this UUID equals another UUID by value.
func (u *UUID) Equals(another *UUID) bool {
	if u == nil && another == nil {
		return true
	}
	if u == nil || another == nil {
		return false
	}
	return bytes.Equal(u.Bytes(), another.Bytes())
}

// New creates a UUID with random value.
func New() UUID {
	var uuid UUID
	common.Must2(rand.Read(uuid.Bytes()))
	uuid[6] = (uuid[6] & 0x0f) | (4 << 4)
	uuid[8] = (uuid[8]&(0xff>>2) | (0x02 << 6))
	return uuid
}

// ParseBytes converts a UUID in byte form to object.
func ParseBytes(b []byte) (UUID, error) {
	var uuid UUID
	if len(b) != len(uuid) {
		return uuid, ErrInvalidLength
	}
	copy(uuid[:], b)
	return uuid, nil
}

// StringFormat classifies a UUID input without retaining the supplied value.
type StringFormat uint8

const (
	FormatInvalid   StringFormat = iota
	FormatName                   // 1 to 30 bytes mapped to a version 5 UUID
	FormatCompact                // 32 hexadecimal digits
	FormatGrouped                // one to three separators at group boundaries
	FormatCanonical              // 8-4-4-4-12 hexadecimal digits
)

func isName(s string) bool {
	return len(s) > 0 && len(s) <= 30
}

// ValidateString reports the form accepted by ParseString. Callers that
// require literal UUIDs can distinguish names without hashing them.
func ValidateString(s string) (StringFormat, error) {
	if isName(s) {
		return FormatName, nil
	}
	if _, err := parseLiteral(s); err != nil {
		return FormatInvalid, err
	}
	switch len(s) {
	case 32:
		return FormatCompact, nil
	case 36:
		return FormatCanonical, nil
	default:
		return FormatGrouped, nil
	}
}

// ParseString parses a UUID literal or maps a 1 to 30 byte name to a UUID.
func ParseString(str string) (UUID, error) {
	if !isName(str) {
		return parseLiteral(str)
	}
	var uuid UUID
	h := sha1.New()
	h.Write(uuid[:])
	h.Write([]byte(str))
	u := h.Sum(nil)[:16]
	u[6] = (u[6] & 0x0f) | (5 << 4)
	u[8] = (u[8]&(0xff>>2) | (0x02 << 6))
	copy(uuid[:], u)
	return uuid, nil
}

func parseLiteral(str string) (UUID, error) {
	if len(str) < 32 || len(str) > 36 {
		return UUID{}, ErrInvalidLength
	}

	var uuid UUID
	text := []byte(str)
	b := uuid.Bytes()
	for i, byteGroup := range byteGroups {
		// Historically each separator between groups is optional.
		if i > 0 && len(text) > 0 && text[0] == '-' {
			text = text[1:]
		}

		if len(text) < byteGroup {
			return UUID{}, ErrInvalidFormat
		}

		if _, err := hex.Decode(b[:byteGroup/2], text[:byteGroup]); err != nil {
			if err == hex.InvalidByteError('-') {
				return UUID{}, ErrInvalidFormat
			}
			return UUID{}, ErrInvalidHex
		}

		text = text[byteGroup:]
		b = b[byteGroup/2:]
	}
	if len(text) != 0 {
		return UUID{}, ErrInvalidFormat
	}

	return uuid, nil
}
