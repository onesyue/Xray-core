package internet

import (
	"errors"
	"math"
	"strconv"
)

// Socket options use 32-bit words, including unsigned bit masks.
func socketOptionNumber(s string) (int, bool) {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < math.MinInt32 || n > math.MaxUint32 {
		return 0, false
	}
	return int(n), true
}

// parseOutboundSockopt rejects invalid numbers before they can be applied as
// zero or a saturated value. Do not include option values in logged errors.
func parseOutboundSockopt(custom *CustomSockopt) (level, opt, value int, err error) {
	level = 6 // TCP
	var ok bool
	if custom.Level != "" {
		level, ok = socketOptionNumber(custom.Level)
		if !ok {
			return 0, 0, 0, errors.New("自定义套接字选项的层级无效")
		}
	}
	opt, ok = socketOptionNumber(custom.Opt)
	if !ok {
		return 0, 0, 0, errors.New("自定义套接字选项的编号无效")
	}
	if custom.Type == "int" {
		value, ok = socketOptionNumber(custom.Value)
		if !ok {
			return 0, 0, 0, errors.New("自定义套接字选项的整数值无效")
		}
	}
	return level, opt, value, nil
}

func isTCPSocket(network string) bool {
	switch network {
	case "tcp", "tcp4", "tcp6":
		return true
	default:
		return false
	}
}

func isUDPSocket(network string) bool {
	switch network {
	case "udp", "udp4", "udp6":
		return true
	default:
		return false
	}
}

func (v *SocketConfig) ParseTFOValue() int {
	if v.Tfo == 0 {
		return -1
	}
	tfo := int(v.Tfo)
	if tfo < 0 {
		tfo = 0
	}
	return tfo
}

// Dial should fail on bind errors, return this to indicate such errors.
type BindError struct {
	err error
}

func (e *BindError) Unwrap() error {
	return e.err
}

func (e *BindError) Error() string {
	return "failed to bind to interface: " + e.err.Error()
}

func NewBindError(err error) *BindError {
	return &BindError{
		err: err,
	}
}
