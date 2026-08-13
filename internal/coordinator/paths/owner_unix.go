//go:build unix

package paths

import (
	"io/fs"
	"syscall"
)

// ownedByCurrentUser reports whether info's owning uid is the process uid.
//
// Ownership is checked rather than assumed because the design makes
// these directories the trust boundary for private state. A directory owned
// by another user could be replaced or read out from under the coordinator
// even when its mode bits look correct.
func ownedByCurrentUser(info fs.FileInfo) (bool, error) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		// Fail closed: an unknown stat shape means ownership is unverified,
		// and unverified is not the same as safe.
		return false, nil
	}
	return int(st.Uid) == syscall.Getuid(), nil
}
