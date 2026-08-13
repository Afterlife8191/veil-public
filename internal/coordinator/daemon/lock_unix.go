//go:build unix

package daemon

import (
	"errors"
	"os"
	"syscall"
)

// lockExclusive takes a non-blocking exclusive advisory lock on f.
//
// flock is the right primitive here rather than a PID file: the kernel
// releases it when the holding process dies for any reason, including SIGKILL
// and a power failure, so a crashed coordinator never leaves a lock that has
// to be cleaned up by hand. A PID file would need liveness checking, and a
// recycled PID would make that check lie.
//
// The lock is associated with this open file description, so it is held for as
// long as the file stays open and is released the instant the process exits.
// The daemon therefore keeps the handle for its whole lifetime rather than
// closing it after a successful acquisition.
func lockExclusive(f *os.File) (bool, error) {
	err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, syscall.EWOULDBLOCK):
		return false, nil
	default:
		return false, err
	}
}

// unlockFile releases the advisory lock. Closing the file would do it too;
// releasing explicitly makes the shutdown order legible.
func unlockFile(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
}
