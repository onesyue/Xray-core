//go:build windows

package freedom

import (
	"errors"
	"syscall"
)

const (
	wsaeacces        syscall.Errno = 10013
	wsaeinval        syscall.Errno = 10022
	wsaeafnosupport  syscall.Errno = 10047
	wsaeaddrnotavail syscall.Errno = 10049
	wsaenetdown      syscall.Errno = 10050
	wsaenetunreach   syscall.Errno = 10051
	wsaeconnrefused  syscall.Errno = 10061
	wsaehostdown     syscall.Errno = 10064
	wsaehostunreach  syscall.Errno = 10065
)

func isDeterministicDialErrno(err error) bool {
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return false
	}
	switch errno {
	case syscall.ECONNREFUSED, wsaeconnrefused,
		syscall.ENETUNREACH, wsaenetunreach,
		syscall.EHOSTUNREACH, wsaehostunreach,
		wsaehostdown, wsaenetdown,
		syscall.EACCES, syscall.EPERM, wsaeacces,
		syscall.EAFNOSUPPORT, wsaeafnosupport,
		syscall.EADDRNOTAVAIL, wsaeaddrnotavail,
		syscall.EINVAL, wsaeinval:
		return true
	default:
		return false
	}
}
