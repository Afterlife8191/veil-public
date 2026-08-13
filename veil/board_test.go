package veil

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestBoardClaimLeave(t *testing.T) {
	root := initRoot(t)

	if err := SaveRow(root, Row{Agent: "builder-1", Role: "builder", Task: "feature_A", Status: "active"}); err != nil {
		t.Fatal(err)
	}
	if err := SaveRow(root, Row{Agent: "builder-2", Role: "builder", Task: "feature_B", Status: "active"}); err != nil {
		t.Fatal(err)
	}

	rows, err := LoadRows(root)
	if err != nil || len(rows) != 2 {
		t.Fatalf("expected 2 rows, got %d (%v)", len(rows), err)
	}

	// Updated is stamped.
	r, ok, _ := LoadRow(root, "builder-1")
	if !ok || r.Updated == "" {
		t.Errorf("row should exist with Updated set: %+v", r)
	}

	// Remove one.
	if err := RemoveRow(root, "builder-1"); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := LoadRow(root, "builder-1"); ok {
		t.Error("row should be gone after remove")
	}
	if rows, _ := LoadRows(root); len(rows) != 1 {
		t.Errorf("expected 1 row after remove, got %d", len(rows))
	}

	// Removing a nonexistent row is a no-op.
	if err := RemoveRow(root, "ghost"); err != nil {
		t.Errorf("removing missing row should be nil, got %v", err)
	}
}

func TestBoardRejectsUnsafeAgent(t *testing.T) {
	root := initRoot(t)
	if err := SaveRow(root, Row{Agent: "../../outside-board", Task: "probe"}); err == nil {
		t.Error("SaveRow with traversal agent should fail")
	}
	if _, _, err := LoadRow(root, "../../x"); err == nil {
		t.Error("LoadRow with traversal agent should fail")
	}
	if err := RemoveRow(root, "../../x"); err == nil {
		t.Error("RemoveRow with traversal agent should fail")
	}
	if escaped, _ := filepath.Glob(filepath.Join(root, "..", "outside-board*")); len(escaped) != 0 {
		t.Errorf("board file escaped .veil/: %v", escaped)
	}
}

func TestSaveRowRejectsInvalidRole(t *testing.T) {
	root := initRoot(t)
	// Valid agent but invalid role must not persist (keeps board/whoami clean).
	if err := SaveRow(root, Row{Agent: "builder-2", Role: "bad role", Task: "x"}); err == nil {
		t.Error("SaveRow with invalid role should fail")
	}
	if _, ok, _ := LoadRow(root, "builder-2"); ok {
		t.Error("no row should have been written for an invalid role")
	}
}

func TestRenderBoard(t *testing.T) {
	root := initRoot(t)
	if err := SaveRow(root, Row{Agent: "archivist", Role: "archivist", Task: "audit", Status: "active"}); err != nil {
		t.Fatal(err)
	}
	if err := RenderBoard(root); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(root, "BOARD.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "archivist") || !strings.Contains(string(data), "audit") {
		t.Errorf("BOARD.md missing expected content:\n%s", data)
	}
}
