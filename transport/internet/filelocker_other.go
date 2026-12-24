//go:build !windows
// +build !windows

package internet

import (
	"context"
	"os"

	"github.com/xtls/xray-core/common/errors"
	"golang.org/x/sys/unix"
)

// Acquire waits for other lockers, but never waits on its own lock.
func (fl *FileLocker) Acquire() error {
	fl.mu.Lock()
	defer fl.mu.Unlock()
	if fl.file != nil {
		return errors.New("file lock already held: ", fl.path)
	}
	f, err := os.OpenFile(fl.path, os.O_CREATE|os.O_RDWR, 0o666)
	if err != nil {
		return err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX); err != nil {
		f.Close()
		return errors.New("failed to lock file: ", fl.path).Base(err)
	}
	fl.file = f
	return nil
}

// Release leaves the file in place so waiters and new callers lock the same inode.
func (fl *FileLocker) Release() {
	fl.mu.Lock()
	defer fl.mu.Unlock()
	if fl.file == nil {
		return
	}
	if err := unix.Flock(int(fl.file.Fd()), unix.LOCK_UN); err != nil {
		errors.LogInfoInner(context.Background(), err, "failed to unlock file: ", fl.path)
	}
	if err := fl.file.Close(); err != nil {
		errors.LogInfoInner(context.Background(), err, "failed to close file: ", fl.path)
	}
	fl.file = nil
}
