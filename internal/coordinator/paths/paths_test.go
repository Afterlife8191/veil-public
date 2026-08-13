package paths

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestResolveUsesXDGEnvironment(t *testing.T) {
	state := t.TempDir()
	config := t.TempDir()
	runtime := t.TempDir()
	t.Setenv("XDG_STATE_HOME", state)
	t.Setenv("XDG_CONFIG_HOME", config)
	t.Setenv("XDG_RUNTIME_DIR", runtime)

	p, err := Resolve()
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}

	// The layout is quoted from the design.
	checks := []struct {
		name string
		got  string
		want string
	}{
		{"state dir", p.StateDir, filepath.Join(state, "veil")},
		{"config dir", p.ConfigDir, filepath.Join(config, "veil")},
		{"runtime dir", p.RuntimeDir, filepath.Join(runtime, "veil")},
		{"database", p.DB, filepath.Join(state, "veil", "veil.db")},
		{"owner token", p.Token, filepath.Join(state, "veil", "owner.token")},
		{"coordinator lock", p.Lock, filepath.Join(state, "veil", "coordinator.lock")},
		{"log dir", p.LogDir, filepath.Join(state, "veil", "logs")},
		{"socket", p.Socket, filepath.Join(runtime, "veil", "veil.sock")},
	}
	for _, c := range checks {
		// t.TempDir can itself sit under a symlink (/tmp -> /private/tmp),
		// and Resolve evaluates those, so compare against the evaluated form.
		want := evalExistingPrefix(c.want)
		if c.got != want {
			t.Errorf("%s = %q, want %q", c.name, c.got, want)
		}
	}
}

func TestResolveFallsBackWhenUnset(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_STATE_HOME", "")
	t.Setenv("XDG_CONFIG_HOME", "")
	t.Setenv("XDG_RUNTIME_DIR", "")

	p, err := Resolve()
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if want := evalExistingPrefix(filepath.Join(home, ".local", "state", "veil")); p.StateDir != want {
		t.Errorf("state dir = %q, want %q", p.StateDir, want)
	}
	if want := evalExistingPrefix(filepath.Join(home, ".config", "veil")); p.ConfigDir != want {
		t.Errorf("config dir = %q, want %q", p.ConfigDir, want)
	}
	if !strings.HasPrefix(p.RuntimeDir, "/run/user/") {
		t.Errorf("runtime dir = %q, want a /run/user/<uid> fallback", p.RuntimeDir)
	}
}

// TestResolveRejectsRelativeXDG covers the case where a relative XDG value
// would otherwise put private state somewhere that moves with the caller's
// working directory.
func TestResolveRejectsRelativeXDG(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_STATE_HOME", "relative/state")
	t.Setenv("XDG_CONFIG_HOME", "../escape")
	t.Setenv("XDG_RUNTIME_DIR", "")

	p, err := Resolve()
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if !filepath.IsAbs(p.StateDir) {
		t.Errorf("state dir %q is not absolute", p.StateDir)
	}
	if want := evalExistingPrefix(filepath.Join(home, ".local", "state", "veil")); p.StateDir != want {
		t.Errorf("relative XDG_STATE_HOME was honored: got %q, want fallback %q", p.StateDir, want)
	}
	if strings.Contains(p.ConfigDir, "escape") {
		t.Errorf("relative XDG_CONFIG_HOME was honored: %q", p.ConfigDir)
	}
}

// TestResolveEvaluatesSymlinks proves the checks later inspect the real
// directory, not a link that could be repointed.
func TestResolveEvaluatesSymlinks(t *testing.T) {
	real := t.TempDir()
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(real, link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	t.Setenv("XDG_STATE_HOME", link)
	t.Setenv("XDG_CONFIG_HOME", link)
	t.Setenv("XDG_RUNTIME_DIR", link)

	p, err := Resolve()
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	want := filepath.Join(evalExistingPrefix(real), "veil")
	if p.StateDir != want {
		t.Errorf("state dir = %q, want the symlink resolved to %q", p.StateDir, want)
	}
}

// TestResolveEvaluatesSymlinkedAncestorOfMissingDir covers the real startup
// case: the veil directory does not exist yet, but an ancestor is a symlink.
func TestResolveEvaluatesSymlinkedAncestorOfMissingDir(t *testing.T) {
	real := t.TempDir()
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(real, link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	// Point XDG at a subdirectory that does not exist under the symlink.
	t.Setenv("XDG_STATE_HOME", filepath.Join(link, "missing"))
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())

	p, err := Resolve()
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	// Compare exactly rather than substring-matching for "link": t.TempDir
	// embeds the test name in the path, so a Contains check would match this
	// test's own name rather than an unresolved component.
	want := filepath.Join(evalExistingPrefix(real), "missing", "veil")
	if p.StateDir != want {
		t.Errorf("state dir = %q, want the symlinked ancestor resolved to %q", p.StateDir, want)
	}
	if p.StateDir == filepath.Join(link, "missing", "veil") {
		t.Errorf("state dir %q kept the unresolved symlink path", p.StateDir)
	}
}

func TestEnsureDirCreatesPrivateDirectories(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "a", "b", "veil")

	if err := EnsureDir(dir); err != nil {
		t.Fatalf("EnsureDir: %v", err)
	}
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if got := info.Mode().Perm(); got != DirMode {
		t.Fatalf("mode = %#o, want %#o", got, DirMode)
	}
	// Idempotent.
	if err := EnsureDir(dir); err != nil {
		t.Fatalf("second EnsureDir: %v", err)
	}
}

func TestEnsureStateDirCreatesLogs(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())

	p, err := Resolve()
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if err := p.EnsureStateDir(); err != nil {
		t.Fatalf("EnsureStateDir: %v", err)
	}
	for _, dir := range []string{p.StateDir, p.LogDir} {
		if err := VerifyDir(dir); err != nil {
			t.Errorf("VerifyDir(%s): %v", dir, err)
		}
	}
	if err := p.EnsureConfigDir(); err != nil {
		t.Fatalf("EnsureConfigDir: %v", err)
	}
	if err := p.EnsureRuntimeDir(); err != nil {
		t.Fatalf("EnsureRuntimeDir: %v", err)
	}
}

func TestVerifyDirRejects(t *testing.T) {
	base := t.TempDir()

	t.Run("too permissive", func(t *testing.T) {
		dir := filepath.Join(base, "loose")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		err := VerifyDir(dir)
		if err == nil {
			t.Fatal("VerifyDir accepted a 0755 directory")
		}
		if !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("error = %v, want ErrUnsafePath", err)
		}
		// The error must be actionable.
		if !strings.Contains(err.Error(), "chmod") {
			t.Errorf("error %q does not tell the operator how to fix it", err)
		}
	})

	t.Run("group readable", func(t *testing.T) {
		dir := filepath.Join(base, "group")
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0o740); err != nil {
			t.Fatal(err)
		}
		if err := VerifyDir(dir); err == nil {
			t.Fatal("VerifyDir accepted a group-readable directory")
		}
	})

	t.Run("regular file", func(t *testing.T) {
		f := filepath.Join(base, "file")
		if err := os.WriteFile(f, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := VerifyDir(f); err == nil {
			t.Fatal("VerifyDir accepted a regular file")
		}
	})

	t.Run("symlink to a good directory", func(t *testing.T) {
		target := filepath.Join(base, "target")
		if err := os.Mkdir(target, 0o700); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(base, "linkdir")
		if err := os.Symlink(target, link); err != nil {
			t.Skipf("symlinks unavailable: %v", err)
		}
		// Even though the target is fine, a symlink means the verified path
		// and the used path can be made to differ later.
		if err := VerifyDir(link); err == nil {
			t.Fatal("VerifyDir accepted a symlink")
		}
	})

	t.Run("missing", func(t *testing.T) {
		if err := VerifyDir(filepath.Join(base, "absent")); err == nil {
			t.Fatal("VerifyDir accepted a missing directory")
		}
	})
}

func TestCreateExclusive(t *testing.T) {
	base := t.TempDir()
	path := filepath.Join(base, "owner.token")

	f, err := CreateExclusive(path)
	if err != nil {
		t.Fatalf("CreateExclusive: %v", err)
	}
	if _, err := f.WriteString("secret"); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != FileMode {
		t.Fatalf("mode = %#o, want %#o", got, FileMode)
	}
	if err := VerifyPrivateFile(path); err != nil {
		t.Fatalf("VerifyPrivateFile: %v", err)
	}

	// A second create must fail rather than overwrite an existing secret.
	if _, err := CreateExclusive(path); err == nil {
		t.Fatal("CreateExclusive overwrote an existing file")
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "secret" {
		t.Fatalf("existing content was disturbed: %q, %v", data, err)
	}
}

// TestCreateExclusiveRefusesSymlinkTarget is the planted-symlink case: O_EXCL
// must refuse rather than write a secret through a link.
func TestCreateExclusiveRefusesSymlinkTarget(t *testing.T) {
	base := t.TempDir()
	victim := filepath.Join(base, "victim")
	if err := os.WriteFile(victim, []byte("original"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(base, "owner.token")
	if err := os.Symlink(victim, link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}

	if _, err := CreateExclusive(link); err == nil {
		t.Fatal("CreateExclusive followed a planted symlink")
	}
	data, err := os.ReadFile(victim)
	if err != nil || string(data) != "original" {
		t.Fatalf("symlink target was modified: %q, %v", data, err)
	}
}

func TestVerifyPrivateFileRejects(t *testing.T) {
	base := t.TempDir()

	t.Run("too permissive", func(t *testing.T) {
		p := filepath.Join(base, "loose")
		if err := os.WriteFile(p, nil, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, 0o644); err != nil {
			t.Fatal(err)
		}
		err := VerifyPrivateFile(p)
		if err == nil {
			t.Fatal("VerifyPrivateFile accepted a 0644 file")
		}
		if !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("error = %v, want ErrUnsafePath", err)
		}
	})

	t.Run("directory", func(t *testing.T) {
		if err := VerifyPrivateFile(base); err == nil {
			t.Fatal("VerifyPrivateFile accepted a directory")
		}
	})

	t.Run("symlink", func(t *testing.T) {
		target := filepath.Join(base, "target-file")
		if err := os.WriteFile(target, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(base, "link-file")
		if err := os.Symlink(target, link); err != nil {
			t.Skipf("symlinks unavailable: %v", err)
		}
		if err := VerifyPrivateFile(link); err == nil {
			t.Fatal("VerifyPrivateFile accepted a symlink")
		}
	})

	t.Run("missing", func(t *testing.T) {
		if err := VerifyPrivateFile(filepath.Join(base, "absent")); err == nil {
			t.Fatal("VerifyPrivateFile accepted a missing file")
		}
	})
}

func TestTightenPrivateFile(t *testing.T) {
	base := t.TempDir()
	p := filepath.Join(base, "veil.db")
	// Simulate SQLite creating the database under a permissive umask.
	if err := os.WriteFile(p, []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(p, 0o644); err != nil {
		t.Fatal(err)
	}

	if err := TightenPrivateFile(p); err != nil {
		t.Fatalf("TightenPrivateFile: %v", err)
	}
	info, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != FileMode {
		t.Fatalf("mode = %#o, want %#o", got, FileMode)
	}
	if data, err := os.ReadFile(p); err != nil || string(data) != "data" {
		t.Fatalf("content changed: %q, %v", data, err)
	}
}

func TestTightenPrivateFileRejectsSymlink(t *testing.T) {
	base := t.TempDir()
	target := filepath.Join(base, "target")
	if err := os.WriteFile(target, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(base, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if err := TightenPrivateFile(link); err == nil {
		t.Fatal("TightenPrivateFile followed a symlink")
	}
	info, err := os.Lstat(target)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o644 {
		t.Fatalf("symlink target mode changed to %#o", got)
	}
}
