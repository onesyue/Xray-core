//go:build plan9

package freedom

func isDeterministicDialErrno(error) bool {
	return false
}
