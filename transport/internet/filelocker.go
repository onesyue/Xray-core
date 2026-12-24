package internet

import (
	"os"
	"sync"
)

// FileLocker serializes access to a Unix domain socket.
type FileLocker struct {
	path string
	mu   sync.Mutex
	file *os.File
}
