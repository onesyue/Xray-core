//go:build !windows && !plan9

package freedom

import (
	"errors"
	"syscall"
)

func isDeterministicDialErrno(err error) bool {
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return false
	}
	switch errno {
	case syscall.ECONNREFUSED,
		syscall.ENETUNREACH,
		syscall.EHOSTUNREACH,
		syscall.EHOSTDOWN,
		syscall.ENETDOWN,
		syscall.EACCES,
		syscall.EPERM,
		syscall.EAFNOSUPPORT,
		syscall.EADDRNOTAVAIL,
		syscall.EINVAL:
		return true
	default:
		return false
	}
}
