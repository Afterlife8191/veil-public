package veil

import (
	"fmt"
	"os"
	"path/filepath"
)

// DirName is the per-project Veil data directory.
const DirName = ".veil"

// FindRoot locates the .veil directory to operate on. Precedence:
//
//	homeFlag (if non-empty) → $VEIL_HOME → nearest .veil/ walking up from CWD.
//
// The returned path is the .veil directory itself, not the project root.
func FindRoot(homeFlag string) (string, error) {
	if homeFlag != "" {
		return filepath.Abs(homeFlag)
	}
	if env := os.Getenv("VEIL_HOME"); env != "" {
		return filepath.Abs(env)
	}
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		cand := filepath.Join(dir, DirName)
		if fi, err := os.Stat(cand); err == nil && fi.IsDir() {
			return cand, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	return "", fmt.Errorf("no %s/ found (run `veil init`, or set $VEIL_HOME)", DirName)
}

// Init creates the .veil scaffold under projectDir and returns the root path.
// It is idempotent.
func Init(projectDir string) (string, error) {
	root := filepath.Join(projectDir, DirName)
	for _, r := range Roles {
		for _, state := range []string{"new", "cur"} {
			if err := os.MkdirAll(filepath.Join(root, "inbox", r, state), 0o755); err != nil {
				return "", err
			}
		}
	}
	for _, d := range []string{"archive", "board"} {
		if err := os.MkdirAll(filepath.Join(root, d), 0o755); err != nil {
			return "", err
		}
	}
	if err := RenderBoard(root); err != nil {
		return "", err
	}
	return root, nil
}

// atomicWrite writes content to path via a temp file in the same directory
// followed by an atomic rename, so a concurrent reader never sees a partial
// file. The temp file shares the destination's filesystem so rename is atomic.
// It overwrites an existing path — intended for board rows and rendered files.
func atomicWrite(path, content string) error {
	tmpName, err := writeTemp(path, content)
	if err != nil {
		return err
	}
	defer os.Remove(tmpName) // no-op after a successful rename
	return os.Rename(tmpName, path)
}

// writeNew writes content to path only if path does not already exist, without
// ever overwriting. It returns an error satisfying errors.Is(err, os.ErrExist)
// on collision. Used for message files, whose ids must be unique.
func writeNew(path, content string) error {
	tmpName, err := writeTemp(path, content)
	if err != nil {
		return err
	}
	defer os.Remove(tmpName)
	// os.Link fails with EEXIST if path exists, giving an atomic create-exclusive
	// finalize (os.Rename would silently overwrite).
	return os.Link(tmpName, path)
}

// writeTemp writes content to a fresh temp file in path's directory and returns
// its name. The caller finalizes it via rename or link.
func writeTemp(path, content string) (string, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return "", err
	}
	if _, err := tmp.WriteString(content); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return "", err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmp.Name())
		return "", err
	}
	return tmp.Name(), nil
}
