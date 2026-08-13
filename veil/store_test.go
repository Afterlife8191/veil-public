package veil

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

func initRoot(t *testing.T) string {
	t.Helper()
	root, err := Init(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func mustSend(t *testing.T, root, to, priority string) string {
	t.Helper()
	id, err := Send(root, Meta{From: "planner", To: to, Type: "handoff", Priority: priority}, "body text here")
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestSendListReadDone(t *testing.T) {
	root := initRoot(t)
	mustSend(t, root, "builder", "normal")

	boxes := []string{"builder"}
	items, err := List(root, boxes, []string{StateNew})
	if err != nil || len(items) != 1 {
		t.Fatalf("expected 1 unread, got %d (%v)", len(items), err)
	}

	// Read marks it read: new -> cur.
	if _, _, err := Read(root, items[0], false); err != nil {
		t.Fatal(err)
	}
	if got, _ := List(root, boxes, []string{StateNew}); len(got) != 0 {
		t.Errorf("expected 0 unread after read, got %d", len(got))
	}
	cur, _ := List(root, boxes, []string{StateCur})
	if len(cur) != 1 {
		t.Fatalf("expected 1 in cur, got %d", len(cur))
	}

	// Done archives it.
	if err := Done(root, cur[0]); err != nil {
		t.Fatal(err)
	}
	if got, _ := List(root, boxes, []string{StateNew, StateCur}); len(got) != 0 {
		t.Errorf("expected inbox empty after done, got %d", len(got))
	}
	archived, _ := filepath.Glob(filepath.Join(root, "archive", "*", "*.md"))
	if len(archived) != 1 {
		t.Errorf("expected 1 archived message, got %d", len(archived))
	}
}

func TestPeekDoesNotMove(t *testing.T) {
	root := initRoot(t)
	mustSend(t, root, "builder", "normal")
	items, _ := List(root, []string{"builder"}, []string{StateNew})
	if _, _, err := Read(root, items[0], true); err != nil {
		t.Fatal(err)
	}
	if got, _ := List(root, []string{"builder"}, []string{StateNew}); len(got) != 1 {
		t.Errorf("peek should leave message unread, got %d unread", len(got))
	}
}

func TestUnreadSortsUrgentFirst(t *testing.T) {
	root := initRoot(t)
	mustSend(t, root, "builder", "normal")
	mustSend(t, root, "builder", "urgent")
	items, _ := List(root, []string{"builder"}, []string{StateNew})
	if len(items) != 2 || items[0].Meta.Priority != "urgent" {
		t.Errorf("urgent should sort first: %+v", items)
	}
}

func TestFindByPrefixAndAmbiguity(t *testing.T) {
	root := initRoot(t)
	id := mustSend(t, root, "builder", "normal")
	mustSend(t, root, "builder", "normal")
	boxes := []string{"builder"}

	if it, err := Find(root, boxes, id); err != nil || it.ID != id {
		t.Errorf("exact find failed: %v", err)
	}
	// The shared date-stamp prefix matches both -> ambiguous.
	if _, err := Find(root, boxes, "2026"); err == nil {
		t.Error("expected ambiguity error for shared prefix")
	}
	if _, err := Find(root, boxes, "nomatch"); err == nil {
		t.Error("expected no-match error")
	}
}

func TestSendRejectsUnsafeIdentifiers(t *testing.T) {
	root := initRoot(t)
	// Traversal in recipient must be rejected before any write.
	if _, err := Send(root, Meta{From: "planner", To: "../../escaped", Type: "fyi"}, "probe"); err == nil {
		t.Error("send to traversal recipient should fail")
	}
	// Traversal in sender (from VEIL_AGENT) must be rejected.
	if _, err := Send(root, Meta{From: "../../senderbox", To: "builder", Type: "fyi"}, "probe"); err == nil {
		t.Error("send with traversal sender should fail")
	}
	// Nothing escaped the .veil root.
	if escaped, _ := filepath.Glob(filepath.Join(root, "..", "escaped*")); len(escaped) != 0 {
		t.Errorf("files escaped .veil/: %v", escaped)
	}
}

func TestListRejectsUnsafeBox(t *testing.T) {
	root := initRoot(t)
	if _, err := List(root, []string{"../../etc"}, []string{StateNew}); err == nil {
		t.Error("List with traversal box should fail")
	}
}

func TestSendNeverOverwrites(t *testing.T) {
	// Two messages to the same box must both survive even though the design
	// permits same-second name collisions (create-exclusive + retry).
	root := initRoot(t)
	a, err := Send(root, Meta{From: "planner", To: "builder", Type: "fyi"}, "one")
	if err != nil {
		t.Fatal(err)
	}
	b, err := Send(root, Meta{From: "planner", To: "builder", Type: "fyi"}, "two")
	if err != nil {
		t.Fatal(err)
	}
	if a == b {
		t.Fatalf("two sends produced the same id %q", a)
	}
	items, _ := List(root, []string{"builder"}, []string{StateNew})
	if len(items) != 2 {
		t.Errorf("expected 2 distinct messages, got %d", len(items))
	}
}

func TestConcurrentSend(t *testing.T) {
	root := initRoot(t)
	const n = 50
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := Send(root, Meta{From: "a", To: "builder", Type: "fyi"}, "concurrent body"); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	items, _ := List(root, []string{"builder"}, []string{StateNew})
	if len(items) != n {
		t.Errorf("expected %d messages, got %d (filename collision?)", n, len(items))
	}
}

func TestConcurrentReadExactlyOneWins(t *testing.T) {
	root := initRoot(t)
	mustSend(t, root, "builder", "normal")
	items, _ := List(root, []string{"builder"}, []string{StateNew})
	it := items[0]

	var wins, misses atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, err := Read(root, it, false)
			switch {
			case err == nil:
				wins.Add(1)
			case errors.Is(err, os.ErrNotExist):
				misses.Add(1)
			default:
				t.Error("unexpected error:", err)
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Errorf("expected exactly 1 reader to win, got %d (misses %d)", wins.Load(), misses.Load())
	}
}
