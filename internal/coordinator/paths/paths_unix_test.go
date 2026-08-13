//go:build unix

package paths

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

// TestEnsureDirDefeatsPermissiveUmask is the case a plain MkdirAll gets wrong.
//
// MkdirAll's mode argument is masked by the process umask, so under the very
// common 0022 a directory asked for as 0700 lands as 0755 and private state
// becomes world-readable. EnsureDir must produce 0700 regardless.
//
// This test mutates process-global state, so it must never run in parallel
// with another test that creates files.
func TestEnsureDirDefeatsPermissiveUmask(t *testing.T) {
	old := syscall.Umask(0o022)
	t.Cleanup(func() { syscall.Umask(old) })

	dir := filepath.Join(t.TempDir(), "veil")
	if err := EnsureDir(dir); err != nil {
		t.Fatalf("EnsureDir: %v", err)
	}
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != DirMode {
		t.Fatalf("mode under umask 0022 = %#o, want %#o", got, DirMode)
	}
}

// TestCreateExclusiveDefeatsPermissiveUmask covers the same hazard for the
// owner token, where a 0644 result would publish the coordinator's bearer
// token to every local account.
func TestCreateExclusiveDefeatsPermissiveUmask(t *testing.T) {
	old := syscall.Umask(0o022)
	t.Cleanup(func() { syscall.Umask(old) })

	path := filepath.Join(t.TempDir(), "owner.token")
	f, err := CreateExclusive(path)
	if err != nil {
		t.Fatalf("CreateExclusive: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != FileMode {
		t.Fatalf("mode under umask 0022 = %#o, want %#o", got, FileMode)
	}
	if err := VerifyPrivateFile(path); err != nil {
		t.Fatalf("VerifyPrivateFile: %v", err)
	}
}

// TestEnsureDirTightensExistingLooseDirectory covers an upgrade from a build
// that created the directory without tightening it.
func TestEnsureDirTightensExistingLooseDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "veil")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o777); err != nil {
		t.Fatal(err)
	}

	if err := EnsureDir(dir); err != nil {
		t.Fatalf("EnsureDir on a loose directory: %v", err)
	}
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != DirMode {
		t.Fatalf("mode = %#o, want %#o", got, DirMode)
	}
}

// TestOwnedByCurrentUser exercises the ownership predicate against a file we
// definitely own. The negative case needs a second uid and therefore belongs
// in an integration environment, not the offline unit suite; VerifyDir's
// ownership branch is covered there by construction.
func TestOwnedByCurrentUser(t *testing.T) {
	p := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(p, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	info, err := os.Lstat(p)
	if err != nil {
		t.Fatal(err)
	}
	owned, err := ownedByCurrentUser(info)
	if err != nil {
		t.Fatalf("ownedByCurrentUser: %v", err)
	}
	if !owned {
		t.Fatalf("a file we just created reports not owned by uid %d", os.Getuid())
	}
}
