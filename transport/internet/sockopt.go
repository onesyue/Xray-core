package internet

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
	tfo := v.GetTfo()
	if tfo == 0 {
		return -1
	}
	return max(0, int(tfo))
}

// Dial should fail on bind errors, return this to indicate such errors.
type BindError struct {
	err error
}

func (e *BindError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

func (e *BindError) Error() string {
	if e.Unwrap() == nil {
		return "绑定网络接口失败"
	}
	return "failed to bind to interface: " + e.err.Error()
}

func NewBindError(err error) *BindError {
	return &BindError{
		err: err,
	}
}
