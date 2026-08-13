// Package paths resolves Veil v2's XDG storage locations and creates them
// with the private modes the design requires.
//
// It sits below every other coordinator package. The store needs the database
// path; the daemon needs the lock, owner token, socket, and log
// paths from the same resolution, and resolving them in two places is how the
// two would eventually disagree about which directory is actually protected.
//
// Package placement note: the plan lists the target coordinator packages and
// does not name this one. It is added deliberately rather than folding path
// resolution into store, because the socket and owner token belong to the
// daemon layer, and having httpapi reach into store for a path would invert
// the dependency direction the design requires. The package imports nothing from
// coordinator, so it introduces no cycle.
package paths

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// Directory and file modes from the design.
const (
	// DirMode is the mode for state, config, runtime, and log directories.
	DirMode fs.FileMode = 0o700
	// FileMode is the mode for files holding private state.
	FileMode fs.FileMode = 0o600
)

// ErrUnsafePath reports a path whose type, ownership, or permissions make it
// unsafe to hold private state.
var ErrUnsafePath = errors.New("unsafe path")

// Paths are Veil v2's resolved storage locations.
//
// Every path has already had symlinks evaluated, so a later check sees what
// the kernel will see rather than what a link claims.
type Paths struct {
	// StateDir holds the database, owner token, coordinator lock, and logs.
	StateDir string
	// ConfigDir holds non-secret configuration only.
	ConfigDir string
	// RuntimeDir holds the Unix socket.
	RuntimeDir string

	DB     string
	Token  string
	Lock   string
	LogDir string
	Socket string
}

// Resolve applies the design's XDG resolution with platform fallbacks.
//
// Symlinks are evaluated along the longest existing prefix of each directory,
// so a not-yet-created directory still resolves through existing symlinked
// ancestors. This matters twice: the permission checks below must inspect the
// real directory, and the Codex deny profile probed in the provider spikes must name the same
// real path the kernel enforces on.
func Resolve() (Paths, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return Paths{}, fmt.Errorf("resolve home directory: %w", err)
	}

	state := envOr("XDG_STATE_HOME", filepath.Join(home, ".local", "state"))
	config := envOr("XDG_CONFIG_HOME", filepath.Join(home, ".config"))
	runtime := envOr("XDG_RUNTIME_DIR", fmt.Sprintf("/run/user/%d", os.Getuid()))

	p := Paths{
		StateDir:   evalExistingPrefix(filepath.Join(state, "veil")),
		ConfigDir:  evalExistingPrefix(filepath.Join(config, "veil")),
		RuntimeDir: evalExistingPrefix(filepath.Join(runtime, "veil")),
	}
	p.DB = filepath.Join(p.StateDir, "veil.db")
	p.Token = filepath.Join(p.StateDir, "owner.token")
	p.Lock = filepath.Join(p.StateDir, "coordinator.lock")
	p.LogDir = filepath.Join(p.StateDir, "logs")
	p.Socket = filepath.Join(p.RuntimeDir, "veil.sock")
	return p, nil
}

// envOr returns the environment value for key, or fallback when it is unset
// or not an absolute path.
//
// A relative XDG value is rejected rather than resolved against the working
// directory: the XDG specification requires absolute paths, and honoring a
// relative one would put private state somewhere that changes with the
// caller's cwd.
func envOr(key, fallback string) string {
	if v := os.Getenv(key); filepath.IsAbs(v) {
		return v
	}
	return fallback
}

// evalExistingPrefix resolves symlinks for the longest existing prefix of
// path, leaving not-yet-created trailing components intact.
func evalExistingPrefix(path string) string {
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		return resolved
	}
	clean := filepath.Clean(path)
	dir, base := filepath.Split(clean)
	dir = filepath.Clean(dir)
	if base == "" || dir == clean {
		return clean
	}
	return filepath.Join(evalExistingPrefix(dir), base)
}

// LogFile returns the coordinator's log file inside LogDir.
func (p Paths) LogFile() string { return filepath.Join(p.LogDir, "coordinator.log") }

// EnsureStateDir creates and verifies the state and log directories.
func (p Paths) EnsureStateDir() error {
	if err := EnsureDir(p.StateDir); err != nil {
		return err
	}
	return EnsureDir(p.LogDir)
}

// EnsureConfigDir creates and verifies the configuration directory.
func (p Paths) EnsureConfigDir() error { return EnsureDir(p.ConfigDir) }

// EnsureRuntimeDir creates and verifies the runtime directory.
func (p Paths) EnsureRuntimeDir() error { return EnsureDir(p.RuntimeDir) }

// EnsureDir creates dir with DirMode if needed, then verifies it.
//
// Creation uses MkdirAll, whose mode is masked by the process umask, so the
// directory is verified — and tightened once, if we own it — rather than
// trusted. An existing directory is never silently loosened.
func EnsureDir(dir string) error {
	if err := os.MkdirAll(dir, DirMode); err != nil {
		return fmt.Errorf("create %s: %w", dir, err)
	}
	if err := tightenDir(dir); err != nil {
		return err
	}
	return VerifyDir(dir)
}

// tightenDir removes group and other permission bits from a directory we own.
//
// It exists because a umask such as 0022 makes MkdirAll produce 0755 even
// though DirMode asked for 0700. Chmod is applied only after confirming the
// path is a directory we own, so this cannot be used to change someone
// else's file.
func tightenDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("stat %s: %w", dir, err)
	}
	if !info.IsDir() || info.Mode()&fs.ModeSymlink != 0 {
		return fmt.Errorf("%w: %s is not a directory", ErrUnsafePath, dir)
	}
	owned, err := ownedByCurrentUser(info)
	if err != nil {
		return err
	}
	if !owned {
		// Leave it alone and let VerifyDir produce the ownership error.
		return nil
	}
	if info.Mode().Perm()&^DirMode != 0 {
		if err := os.Chmod(dir, DirMode); err != nil {
			return fmt.Errorf("tighten %s to %o: %w", dir, DirMode, err)
		}
	}
	return nil
}

// VerifyDir rejects a directory that is not a real directory, not owned by
// the current user, or readable/writable beyond the owner.
func VerifyDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("stat %s: %w", dir, err)
	}
	// Lstat plus an explicit symlink check: a symlink here would mean the
	// verified path and the used path can differ.
	if info.Mode()&fs.ModeSymlink != 0 {
		return fmt.Errorf("%w: %s is a symlink", ErrUnsafePath, dir)
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: %s is not a directory", ErrUnsafePath, dir)
	}
	owned, err := ownedByCurrentUser(info)
	if err != nil {
		return err
	}
	if !owned {
		return fmt.Errorf("%w: %s is not owned by uid %d", ErrUnsafePath, dir, os.Getuid())
	}
	if extra := info.Mode().Perm() &^ DirMode; extra != 0 {
		return fmt.Errorf("%w: %s has mode %#o, want %#o (run: chmod %o %s)",
			ErrUnsafePath, dir, info.Mode().Perm(), DirMode, DirMode, dir)
	}
	return nil
}

// VerifyPrivateFile rejects a private file that is not a regular file, not
// owned by the current user, or readable/writable beyond the owner.
func VerifyPrivateFile(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("stat %s: %w", path, err)
	}
	if info.Mode()&fs.ModeSymlink != 0 {
		return fmt.Errorf("%w: %s is a symlink", ErrUnsafePath, path)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: %s is not a regular file", ErrUnsafePath, path)
	}
	owned, err := ownedByCurrentUser(info)
	if err != nil {
		return err
	}
	if !owned {
		return fmt.Errorf("%w: %s is not owned by uid %d", ErrUnsafePath, path, os.Getuid())
	}
	if extra := info.Mode().Perm() &^ FileMode; extra != 0 {
		return fmt.Errorf("%w: %s has mode %#o, want %#o (run: chmod %o %s)",
			ErrUnsafePath, path, info.Mode().Perm(), FileMode, FileMode, path)
	}
	return nil
}

// VerifySocketOwner rejects a path that is not a real socket owned by the
// current user.
//
// It is separate from VerifyPrivateFile because a Unix socket is not a regular
// file, and the daemon needs the distinction: a regular file sitting where the
// socket belongs means something other than a coordinator wrote there, and it
// must never be unlinked as if it were a stale socket. Absence is reported as
// fs.ErrNotExist so a caller can treat "no socket yet" as the ordinary case.
//
// The mode is deliberately not checked here. This is the predicate for
// deciding whether a leftover socket is ours to remove, and a socket left at a
// loose mode by a coordinator that died between binding and chmod is still
// ours — refusing to clean it up would wedge every subsequent start. Mode is
// the live socket's guarantee, checked by VerifyPrivateSocket after binding.
func VerifySocketOwner(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&fs.ModeSocket == 0 {
		return fmt.Errorf("%w: %s is not a socket", ErrUnsafePath, path)
	}
	owned, err := ownedByCurrentUser(info)
	if err != nil {
		return err
	}
	if !owned {
		return fmt.Errorf("%w: %s is not owned by uid %d", ErrUnsafePath, path, os.Getuid())
	}
	return nil
}

// VerifyPrivateSocket additionally requires the mode the design fixes for a live
// socket: no access beyond the owner.
func VerifyPrivateSocket(path string) error {
	if err := VerifySocketOwner(path); err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if extra := info.Mode().Perm() &^ FileMode; extra != 0 {
		return fmt.Errorf("%w: %s has mode %#o, want %#o", ErrUnsafePath, path, info.Mode().Perm(), FileMode)
	}
	return nil
}

// CreateExclusive creates path with FileMode and fails if it already exists.
//
// O_EXCL is what makes this safe to use for the owner token: it cannot
// follow an attacker-planted symlink and it cannot silently overwrite an
// existing secret. The explicit Chmod defeats the umask, which would
// otherwise leave a token at 0644 under a permissive umask.
func CreateExclusive(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, FileMode)
	if err != nil {
		return nil, fmt.Errorf("create %s: %w", path, err)
	}
	if err := f.Chmod(FileMode); err != nil {
		f.Close()
		os.Remove(path)
		return nil, fmt.Errorf("set mode on %s: %w", path, err)
	}
	return f, nil
}

// TightenPrivateFile removes group and other permission bits from an existing
// private file the current user owns, then verifies it.
//
// SQLite creates the database and its -wal/-shm sidecars itself, honoring the
// process umask, so the store calls this after opening to bring them to 0600
// rather than assuming the umask was already strict.
func TightenPrivateFile(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("stat %s: %w", path, err)
	}
	if info.Mode()&fs.ModeSymlink != 0 {
		return fmt.Errorf("%w: %s is a symlink", ErrUnsafePath, path)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: %s is not a regular file", ErrUnsafePath, path)
	}
	owned, err := ownedByCurrentUser(info)
	if err != nil {
		return err
	}
	if owned && info.Mode().Perm()&^FileMode != 0 {
		if err := os.Chmod(path, FileMode); err != nil {
			return fmt.Errorf("tighten %s to %o: %w", path, FileMode, err)
		}
	}
	return VerifyPrivateFile(path)
}
