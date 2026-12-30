package tls

import (
	"encoding/binary"
	"errors"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/protocol"
)

type SniffHeader struct {
	domain string
}

func (h *SniffHeader) Protocol() string {
	return "tls"
}

func (h *SniffHeader) Domain() string {
	return h.domain
}

var (
	errNotTLS         = errors.New("not TLS header")
	errNotClientHello = errors.New("not client hello")
)

func IsValidTLSVersion(major, minor byte) bool {
	if major != 3 {
		return false
	}
	// 1 = TLS 1.0, 4 = TLS 1.3
	if minor < 1 || minor > 4 {
		return false
	}
	return true
}

// ReadClientHello sets h.domain only after parsing a complete ClientHello.
// https://github.com/golang/go/blob/master/src/crypto/tls/handshake_messages.go#L300
func ReadClientHello(data []byte, h *SniffHeader) error {
	if len(data) < 4 {
		return common.ErrNoClue
	}
	if data[0] != 1 { // client_hello
		return errNotClientHello
	}
	bodyLen := int(data[1])<<16 | int(data[2])<<8 | int(data[3])
	if bodyLen > len(data)-4 {
		return common.ErrNoClue
	}
	if bodyLen != len(data)-4 || len(data) < 39 || !IsValidTLSVersion(data[4], data[5]) {
		return errNotClientHello
	}
	sessionIDLen := int(data[38])
	if sessionIDLen > 32 || len(data) < 39+sessionIDLen {
		return errNotClientHello
	}
	data = data[39+sessionIDLen:]
	if len(data) < 2 {
		return errNotClientHello
	}
	// cipherSuiteLen is the number of bytes of cipher suite numbers. Since
	// they are uint16s, the number must be even.
	cipherSuiteLen := int(data[0])<<8 | int(data[1])
	if cipherSuiteLen == 0 || cipherSuiteLen%2 == 1 || len(data) < 2+cipherSuiteLen {
		return errNotClientHello
	}
	data = data[2+cipherSuiteLen:]
	if len(data) < 1 {
		return errNotClientHello
	}
	compressionMethodsLen := int(data[0])
	if compressionMethodsLen == 0 || len(data) < 1+compressionMethodsLen {
		return errNotClientHello
	}
	data = data[1+compressionMethodsLen:]

	if len(data) < 2 {
		return errNotClientHello
	}

	extensionsLength := int(data[0])<<8 | int(data[1])
	data = data[2:]
	if extensionsLength != len(data) {
		return errNotClientHello
	}

	var serverName []byte
	seenServerName := false
	for len(data) != 0 {
		if len(data) < 4 {
			return errNotClientHello
		}
		extension := uint16(data[0])<<8 | uint16(data[1])
		length := int(data[2])<<8 | int(data[3])
		data = data[4:]
		if len(data) < length {
			return errNotClientHello
		}

		if extension == 0x00 { /* extensionServerName */
			d := data[:length]
			if seenServerName || len(d) < 2 {
				return errNotClientHello
			}
			seenServerName = true
			namesLen := int(d[0])<<8 | int(d[1])
			d = d[2:]
			if namesLen == 0 || len(d) != namesLen {
				return errNotClientHello
			}
			for len(d) > 0 {
				if len(d) < 3 {
					return errNotClientHello
				}
				nameType := d[0]
				nameLen := int(d[1])<<8 | int(d[2])
				d = d[3:]
				if nameLen == 0 || len(d) < nameLen {
					return errNotClientHello
				}
				if nameType == 0 {
					if serverName != nil {
						return errNotClientHello
					}
					serverName = d[:nameLen]
					// QUIC separated across packets
					// May cause the serverName to be incomplete
					for _, b := range serverName {
						if b <= ' ' {
							return protocol.ErrProtoNeedMoreData
						}
					}
					// An SNI value may not include a
					// trailing dot. See
					// https://tools.ietf.org/html/rfc6066#section-3.
					if serverName[nameLen-1] == '.' {
						return errNotClientHello
					}
				}
				d = d[nameLen:]
			}
		}
		data = data[length:]
	}

	if serverName == nil {
		return errNotTLS
	}
	h.domain = string(serverName)
	return nil
}

func SniffTLS(b []byte) (*SniffHeader, error) {
	if len(b) < 11 {
		return nil, common.ErrNoClue
	}
	// Record type: Handshake
	if b[0] != 0x16 {
		return nil, errNotTLS
	}
	// Record version
	if !IsValidTLSVersion(b[1], b[2]) {
		return nil, errNotTLS
	}
	// Message type: ClientHello
	if b[5] != 0x01 {
		return nil, errNotClientHello
	}
	// Handshake version
	if !IsValidTLSVersion(b[9], b[10]) {
		return nil, errNotTLS
	}
	headerLen := int(binary.BigEndian.Uint16(b[3:5]))
	// TLS maximum record length
	if headerLen > 16384 {
		return nil, errNotTLS
	}
	// In rare cases, the record might still be incomplete after 2 read operations
	if 5+headerLen > len(b) {
		return nil, protocol.ErrProtoNeedMoreData
	}

	h := &SniffHeader{}
	err := ReadClientHello(b[5:5+headerLen], h)
	if err == nil {
		return h, nil
	}
	return nil, err
}
