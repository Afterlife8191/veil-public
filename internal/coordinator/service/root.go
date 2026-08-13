package service

import (
	"fmt"
	"os"
	"path/filepath"
)

// canonicalRoot resolves a project root to the single spelling the store's
// uniqueness constraint is meaningful against.
//
// the design permits one channel per root and one root per channel. That guarantee
// is only as good as the canonicalization behind it: "." , "./project/",
// "/home/user/project", and a symlink pointing at the same directory are four
// strings and one project, and registering them separately would let the same
// repository run under several channels with independent dispatch policy.
//
// The directory must already exist, because symlinks can only be evaluated
// against something real and a root that does not exist cannot be a project.
// That also means a root is checked once, at registration; a directory that is
// later replaced by a symlink is a filesystem event Veil does not attempt to
// track, and the channel's stored root remains the resolved path recorded here.
func canonicalRoot(root string) (string, error) {
	if root == "" {
		return "", fmt.Errorf("%w: channel root is required", ErrInvalidArgument)
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return "", fmt.Errorf("%w: resolve channel root %q: %w", ErrInvalidArgument, root, err)
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", fmt.Errorf("%w: channel root %q: %w", ErrInvalidArgument, root, err)
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return "", fmt.Errorf("%w: channel root %q: %w", ErrInvalidArgument, root, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%w: channel root %q is not a directory", ErrInvalidArgument, root)
	}
	return resolved, nil
}
