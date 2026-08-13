package veil

import (
	"os"
	"path/filepath"
	"testing"
)

// archiveMsg drops a message straight into archive/<month>/ for export tests.
func archiveMsg(t *testing.T, root, month, id string) {
	t.Helper()
	m := Meta{From: "planner", To: "builder", Type: "handoff", Re: "feat/x"}
	path := filepath.Join(root, "archive", month, id+".md")
	if err := atomicWrite(path, BuildMessage(m, "archived body")); err != nil {
		t.Fatal(err)
	}
}

func TestExport(t *testing.T) {
	root := initRoot(t)
	archiveMsg(t, root, "2026-06", "20260615-120000-aa11_planner_handoff_x")
	archiveMsg(t, root, "2026-07", "20260708-120000-bb22_planner_handoff_x")
	out := filepath.Join(t.TempDir(), "audit")

	n, err := Export(root, out, "")
	if err != nil || n != 2 {
		t.Fatalf("expected 2 exported, got %d (%v)", n, err)
	}
	for _, p := range []string{
		filepath.Join(out, "2026-06", "20260615-120000-aa11_planner_handoff_x.md"),
		filepath.Join(out, "2026-07", "20260708-120000-bb22_planner_handoff_x.md"),
		filepath.Join(out, "INDEX.md"),
	} {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("missing exported file: %s", p)
		}
	}

	// --since bounds the range.
	out2 := filepath.Join(t.TempDir(), "audit2")
	n, err = Export(root, out2, "2026-07")
	if err != nil || n != 1 {
		t.Fatalf("since filter: expected 1, got %d (%v)", n, err)
	}

	// Idempotent: re-running yields the same count.
	n, err = Export(root, out, "")
	if err != nil || n != 2 {
		t.Fatalf("re-run: expected 2, got %d (%v)", n, err)
	}
}

func TestExportEmpty(t *testing.T) {
	root := initRoot(t)
	out := filepath.Join(t.TempDir(), "audit")
	n, err := Export(root, out, "")
	if err != nil || n != 0 {
		t.Fatalf("empty archive: expected 0, got %d (%v)", n, err)
	}
}
