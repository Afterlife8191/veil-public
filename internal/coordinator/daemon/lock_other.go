//go:build !unix

package daemon

import (
	"errors"
	"os"
)

// lockExclusive fails closed on a platform without flock.
//
// Phase 1 targets Linux. Returning an error rather than pretending to
// hold a lock matters: exactly one coordinator may own a state directory, and
// a silently unlocked build would let two of them run against one database,
// which SQLite's WAL and the queue's compare-and-set were never meant to
// substitute for.
func lockExclusive(*os.File) (bool, error) {
	return false, errors.New("single-coordinator locking is not supported on this platform")
}

func unlockFile(*os.File) error { return nil }
