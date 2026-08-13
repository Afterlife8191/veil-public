//go:build !unix

package paths

import (
	"fmt"
	"io/fs"
)

// ownedByCurrentUser fails closed on platforms where this package cannot
// verify file ownership.
//
// Phase 1 targets Linux. Rather than let the coordinator
// build and then run with an unverifiable trust boundary on another platform,
// every ownership check reports an explicit error.
func ownedByCurrentUser(fs.FileInfo) (bool, error) {
	return false, fmt.Errorf("%w: file ownership cannot be verified on this platform; Phase 1 supports Linux only", ErrUnsafePath)
}
